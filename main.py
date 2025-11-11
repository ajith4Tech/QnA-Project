from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Query, Depends, status
from pydantic import BaseModel
from typing import List, Optional, Dict
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.security import OAuth2PasswordRequestForm
from fastapi.templating import Jinja2Templates
from fastapi.requests import Request

from sqlalchemy import Column, Integer, String, ForeignKey, create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
import databases
from dotenv import load_dotenv
import os


# --- Authentication and Authorization Setup (Simplistic Placeholder) ---

load_dotenv()
MODERATOR_PINCODE = os.getenv("MODERATOR_PINCODE")
MODERATOR_USERNAME = "admin"
MODERATOR_PASSWORD = "password"
MODERATOR_TOKEN = "super_secret_moderator_token"

class Token(BaseModel):
    access_token: str
    token_type: str

class User(BaseModel):
    username: str
    is_moderator: bool = False

def get_current_user_role(moderator_token: Optional[str] = Query(None, alias="auth_token")) -> str:
    """Simulates getting the user role based on a simple token."""
    if moderator_token == MODERATOR_TOKEN:
        return "moderator"
    return "guest"

def moderator_required(role: str = Depends(get_current_user_role)):
    """Dependency to ensure the user is a moderator."""
    if role != "moderator":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Operation requires moderator access"
        )
    return role

# --- Database and Model Setup ---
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
    is_disabled = Column(Integer, default=0) # 0 for false, 1 for true


class QuestionDB(Base):
    __tablename__ = "questions"
    id = Column(Integer, primary_key=True, index=True)
    text = Column(String, index=True)
    asked_by = Column(String, default="guest")
    session_id = Column(Integer, ForeignKey("sessions.id"))


Base.metadata.create_all(bind=engine)

app = FastAPI(title="QnA Project")
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.post("/api/verify-pin")
async def verify_pin(request: Request):
    data = await request.json()
    pincode = data.get("pincode")
    if pincode == MODERATOR_PINCODE:
        return {"result": "ok", "access_token": "super_secret_moderator_token"}
    else:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid passcode")


# --- Pydantic Models ---
class Session(BaseModel):
    id: int
    name: str
    description: Optional[str] = None
    speaker: Optional[str] = None
    time: Optional[str] = None
    image_url: Optional[str] = None
    is_disabled: int = 0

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

# --- WebSocket Connection Manager (Modified for Session IDs) ---
class ConnectionManager:
    # Dictionary to store connections grouped by session_id
    # Structure: {session_id: [websocket1, websocket2, ...]}
    def __init__(self):
        self.active_connections: Dict[int, List[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, session_id: int):
        await websocket.accept()
        if session_id not in self.active_connections:
            self.active_connections[session_id] = []
        self.active_connections[session_id].append(websocket)

    def disconnect(self, websocket: WebSocket, session_id: int):
        if session_id in self.active_connections and websocket in self.active_connections[session_id]:
            self.active_connections[session_id].remove(websocket)
            if not self.active_connections[session_id]:
                del self.active_connections[session_id]
    
    # Method to broadcast only to a specific session
    async def broadcast_to_session(self, session_id: int, message: dict):
        if session_id in self.active_connections:
            for connection in self.active_connections[session_id]:
                try:
                    await connection.send_json(message)
                except Exception:
                    # Clean up broken connection
                    self.disconnect(connection, session_id)


manager = ConnectionManager()


@app.on_event("startup")
async def startup():
    await database.connect()


@app.on_event("shutdown")
async def shutdown():
    await database.disconnect()

# --- Moderator Login Endpoint ---
@app.post("/login", response_model=Token)
async def login_moderator(form_data: OAuth2PasswordRequestForm = Depends()):
    if form_data.username == MODERATOR_USERNAME and form_data.password == MODERATOR_PASSWORD:
        return {"access_token": MODERATOR_TOKEN, "token_type": "bearer"}
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Incorrect username or password",
        headers={"WWW-Authenticate": "Bearer"},
    )

# --- WebSocket Endpoint (Modified to accept session_id) ---
@app.websocket("/ws/questions/{session_id}")
async def websocket_endpoint(websocket: WebSocket, session_id: int):
    # Connect with session_id
    await manager.connect(websocket, session_id)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        # Disconnect with session_id
        manager.disconnect(websocket, session_id)


@app.get("/sessions", response_model=List[Session])
async def get_sessions(role: str = Depends(get_current_user_role)):
    if role == "guest":
        query = "SELECT * FROM sessions WHERE is_disabled = 0 ORDER BY id ASC"
    else: # Moderator sees all sessions
        query = "SELECT * FROM sessions ORDER BY id ASC"
    rows = await database.fetch_all(query)
    return [
        Session(
            id=row["id"],
            name=row["name"],
            description=row["description"],
            speaker=row["speaker"],
            time=row["time"],
            image_url=row["image_url"],
            is_disabled=row["is_disabled"],
        )
        for row in rows
    ]


@app.post("/sessions", response_model=Session, dependencies=[Depends(moderator_required)])
async def create_session(session: SessionCreate):
    async with database.transaction():
        session_id = await database.execute(
            """INSERT INTO sessions (name, description, speaker, time, is_disabled) VALUES
                (:name, :description, :speaker, :time, 0)""",
            values=session.dict(),
        )
    return Session(id=session_id, is_disabled=0, **session.dict())


@app.post("/sessions/{session_id}/disable", status_code=204, dependencies=[Depends(moderator_required)])
async def disable_session(session_id: int):
    query = "UPDATE sessions SET is_disabled = 1 WHERE id = :session_id"
    await database.execute(query, values={"session_id": session_id})
    return {"message": "Session disabled"}

@app.post("/sessions/{session_id}/enable", status_code=204, dependencies=[Depends(moderator_required)])
async def enable_session(session_id: int):
    query = "UPDATE sessions SET is_disabled = 0 WHERE id = :session_id"
    await database.execute(query, values={"session_id": session_id})
    return {"message": "Session enabled"}

# --- Post Question Endpoint (Corrected and Simplified) ---
@app.post("/questions", status_code=201, response_model=Question)
async def post_question(request: QuestionRequest):
    # Check if the session is disabled
    session_row = await database.fetch_one(
        "SELECT is_disabled FROM sessions WHERE id = :session_id",
        values={"session_id": request.session_id}
    )
    if session_row is None or session_row["is_disabled"] == 1:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Cannot post question, session is disabled or does not exist."
        )

    # Define the values dictionary directly from the request and default 'asked_by'
    values = {
        "text": request.text,
        "asked_by": "guest",  # Hardcoded default value
        "session_id": request.session_id,
    }
    
    # Execute the INSERT query
    async with database.transaction():
        new_id = await database.execute(
            """INSERT INTO questions (text, asked_by, session_id)
            VALUES (:text, :asked_by, :session_id)""",
            values=values, 
        )
    
    # Construct the Question response model
    question = Question(
        id=new_id, 
        text=request.text, 
        asked_by="guest", 
        session_id=request.session_id
    )
    
    # Broadcast only to clients connected for this session
    await manager.broadcast_to_session(
        question.session_id, 
        {"action": "new_question", "question": question.dict()}
    )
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

# --- Moderator Landing Page ---
@app.get("/", response_class=FileResponse)
async def home_page():
    return FileResponse("static/index.html")

@app.get("/post", response_class=FileResponse)
async def post_page():
    return FileResponse("static/post.html")

@app.get("/read", response_class=FileResponse)
async def read_page():
    return FileResponse("static/read.html")

@app.get("/sessions", response_class=FileResponse)
async def sessions_page():
    return FileResponse("static/sessions.html")