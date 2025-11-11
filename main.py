from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Query
from pydantic import BaseModel
from typing import List, Optional
from fastapi.staticfiles import StaticFiles

from sqlalchemy import Column, Integer, String, ForeignKey, create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
import databases

DATABASE_URL = "sqlite:///./questions.db"

database = databases.Database(DATABASE_URL)
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
Base = declarative_base()
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class SessionDB(Base):
    __tablename__ = "sessions"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)
    description = Column(String, nullable=True)
    speaker = Column(String, nullable=True)
    time = Column(String, nullable=True)
    image_url = Column(String, nullable=True)


class QuestionDB(Base):
    __tablename__ = "questions"
    id = Column(Integer, primary_key=True, index=True)
    text = Column(String, index=True)
    asked_by = Column(String, default="guest")
    session_id = Column(Integer, ForeignKey("sessions.id"))


Base.metadata.create_all(bind=engine)

app = FastAPI(title="QnA Project")
app.mount("/static", StaticFiles(directory="static"), name="static")


class Session(BaseModel):
    id: int
    name: str
    description: Optional[str] = None
    speaker: Optional[str] = None
    time: Optional[str] = None
    image_url: Optional[str] = None


class SessionCreate(BaseModel):
    name: str
    description: Optional[str] = None
    speaker: Optional[str] = None
    time: Optional[str] = None


class Question(BaseModel):
    id: int
    text: str
    asked_by: str
    session_id: int


class QuestionRequest(BaseModel):
    text: str
    session_id: int


class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                self.disconnect(connection)


manager = ConnectionManager()


@app.on_event("startup")
async def startup():
    await database.connect()


@app.on_event("shutdown")
async def shutdown():
    await database.disconnect()


@app.websocket("/ws/questions")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)


@app.get("/sessions", response_model=List[Session])
async def get_sessions():
    rows = await database.fetch_all("SELECT * FROM sessions ORDER BY id ASC")
    return [
        Session(
            id=row["id"],
            name=row["name"],
            description=row["description"],
            speaker=row["speaker"],
            time=row["time"],
            image_url=row["image_url"],
        )
        for row in rows
    ]


@app.post("/sessions", response_model=Session)
async def create_session(session: SessionCreate):
    async with database.transaction():
        session_id = await database.execute(
            """INSERT INTO sessions (name, description, speaker, time) VALUES
                (:name, :description, :speaker, :time)""",
            values=session.dict(),
        )
    return Session(id=session_id, **session.dict())


@app.post("/questions", status_code=201, response_model=Question)
async def post_question(request: QuestionRequest):
    query = QuestionDB(
        text=request.text, asked_by="guest", session_id=request.session_id
    )
    async with database.transaction():
        query_db = await database.execute(
            """INSERT INTO questions (text, asked_by, session_id)
            VALUES (:text, :asked_by, :session_id)""",
            values={
                "text": query.text,
                "asked_by": query.asked_by,
                "session_id": query.session_id,
            },
        )
    new_id = query_db
    question = Question(
        id=new_id, text=query.text, asked_by=query.asked_by,
        session_id=query.session_id
    )
    await manager.broadcast({"action": "new_question",
                            "question": question.dict()})
    return question


@app.get("/questions", response_model=List[Question])
async def get_questions(session_id: int = Query(...)):
    rows = await database.fetch_all(
        """SELECT * FROM questions WHERE session_id = :session_id
            ORDER BY id DESC""",
        values={"session_id": session_id},
    )
    return [
        Question(
            id=row["id"],
            text=row["text"],
            asked_by=row["asked_by"],
            session_id=row["session_id"],
        )
        for row in rows
    ]
