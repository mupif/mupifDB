import logging
logging.basicConfig()
log = logging.getLogger('mupifDB.api.server')
import argparse, sys
import multiprocessing
multiprocessing.current_process().name='mupifDB-API'
_parser=argparse.ArgumentParser()
_parser.add_argument('--export-openapi', default='', metavar='FILE')
cmdline_opts,_=_parser.parse_known_args() # don't error on other args, such as --log-level, consumed by uvicorn.run
if __name__ == '__main__' and not cmdline_opts.export_openapi:
    import uvicorn
    import os
    host=os.environ.get('MUPIFDB_RESTAPI_HOST','0.0.0.0')
    port=int(os.environ.get('MUPIFDB_RESTAPI_PORT','8005'))
    uvicorn.run('main:app', host=host, port=port, reload=True, log_config=None)

from fastapi import APIRouter, FastAPI, UploadFile, Depends, HTTPException, Request, File, Response, status, Header
from fastapi.responses import FileResponse, StreamingResponse, HTMLResponse, JSONResponse, RedirectResponse, PlainTextResponse
from fastapi.middleware.cors import CORSMiddleware
import fastapi, fastapi.exceptions
from fastapi.security import OAuth2PasswordRequestForm, HTTPBearer, HTTPAuthorizationCredentials
from fastapi.staticfiles import StaticFiles

from pymongo import MongoClient
from mupifDB.api.execstats import executionStatusCounts
import tempfile
import zipfile
import importlib
import inspect
import gridfs
import typing
import io
import urllib.parse
import bson, bson.objectid
from bson.errors import InvalidId
from bson.objectid import ObjectId
import psutil
from pymongo import ReturnDocument, ASCENDING
from pydantic import BaseModel, Field
import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__))+"/.")
sys.path.append(os.path.dirname(os.path.abspath(__file__))+"/..")
import mupifDB
import mupif as mp
import Pyro5.api
import pydantic
import json
from typing import Any, Dict, List, Literal, Optional, Iterator, TypeVar, Callable
from rich import print_json
from rich.pretty import pprint
from pathlib import Path

from mupifDB import edm
from mupifDB.api import leases

# EDM Imports
from typing_extensions import Annotated, Self
from typing import Union, Tuple, Set, Dict
import bson.raw_bson
import itertools
import re
import attrdict
import astropy.units as au
import string
from pydantic import ConfigDict
import pymongo

# --- Security Imports ---
from passlib.context import CryptContext
from datetime import datetime, timedelta, timezone
from jose import JWTError, jwt
import uuid
import contextlib
from pymongo.client_session import ClientSession
from pymongo.collection import Collection
from pymongo.database import Database
from pydantic_core import CoreSchema, PydanticCustomError, core_schema

# --- Configuration & Environment ---
DEVELOPMENT = os.environ.get('DEVELOPMENT', False) in ['1','true','True','TRUE']
this_dir = os.path.dirname(os.path.abspath(__file__))
APP_SECRET_KEY = os.environ.get('APP_SECRET_KEY', 'secret_jwt_key')
if not DEVELOPMENT and APP_SECRET_KEY == 'secret_jwt_key':
    APP_SECRET_KEY = os.urandom(24).hex()
HTTPS_ENABLED = os.environ.get('HTTPS_ENABLED', False) in ['1','true','True','TRUE']
SESSION_EXPIRE_MINUTES = 7 * 24 * 60
ACCESS_TOKEN_EXPIRE_MINUTES = 60

MONITOR_SPA_PATH = os.environ.get('MONITOR_SPA_PATH', '/var/lib/mupif/monitor/dist/spa')
MONITOR_INDEX_PATH = os.path.join(MONITOR_SPA_PATH, "index.html")

EDM_VISUALIZER_PATH = os.environ.get('EDM_VISUALIZER_PATH', '/var/lib/mupif/EDMVisualizer/dist')
EDM_VISUALIZER_INDEX_PATH = os.path.join(EDM_VISUALIZER_PATH, "index.html")

#: directory of the Explorer (``Explorer/`` of the DTExplorer repository), served under ``/dt_explorer/``
DT_EXPLORER_PATH = os.environ.get('DT_EXPLORER_PATH', '/var/lib/mupif/DTExplorer/Explorer')

MUPIF_WEB_UI_PATH = os.environ.get('MUPIF_WEB_UI_PATH', f'{this_dir}/../../../mupifWeb')

# --- MongoDB Connection ---
client = MongoClient("mongodb://localhost:"+os.environ.get('MUPIFDB_MONGODB_PORT','27017'))
db = client.MuPIF

from mupifDB import models
from mupifDB.models import User_Model

# --- MongoDB Model Definitions for Authentication ---
        
class Session_Model(BaseModel):
    id: Optional[models.PyObjectId] = Field(alias="_id", default=None)
    session_token: str
    user_id: str # Storing user ID as string (ObjectId converted to string)
    expires_at: datetime
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    class Config:
        arbitrary_types_allowed = True
        json_encoders = {ObjectId: str} # Still works, but V2 handles it via the custom type now

# Ensure indexes for performance (especially for unique fields)
# Note: Ensure these are created only once in a production environment
db.user.create_index([("mail", ASCENDING)], unique=True)
db.session.create_index([("session_token", ASCENDING)], unique=True)


# --- JWT Security Configuration & Utilities ---
ALGORITHM = "HS256"

class TokenData(BaseModel):
    session_id: Optional[str] = None

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

def verify_password(plain_password, hashed_password):
    return pwd_context.verify(plain_password, hashed_password)

def get_password_hash(password):
    return pwd_context.hash(password)

def create_access_token(data: dict, expires_delta: Optional[timedelta] = None):
    """Creates a signed JWT token containing the session_id."""
    to_encode = data.copy()
    now = datetime.now(timezone.utc)
    if expires_delta:
        expire = now + expires_delta
    else:
        expire = now + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    
    to_encode.update({"exp": expire, "sub": "access", "iat": now})
    encoded_jwt = jwt.encode(to_encode, APP_SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

def decode_access_token(token: str):
    """Decodes and validates a JWT token, ensuring the session_id is present."""
    try:
        payload = jwt.decode(token, APP_SECRET_KEY, algorithms=[ALGORITHM])
        session_id: str = str(payload.get("session_id"))
        if session_id is None:
            raise JWTError("Invalid session ID in token")
        token_data = TokenData(session_id=session_id)
    except JWTError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials, token tampered or expired",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return token_data


# --- MongoDB Authentication Functions ---

def db_get_user_by_email(mail: str) -> Optional[User_Model]:
    user_doc = db.user.find_one({"mail": mail})
    if user_doc:
        return User_Model.model_validate(user_doc)
    return None

def get_user_by_id(user_id_str: str) -> Optional[User_Model]:
    try:
        user_doc = db.user.find_one({"_id": ObjectId(user_id_str)})
        if user_doc:
            return User_Model.model_validate(user_doc)
        return None
    except InvalidId:
        return None

def create_user(user: OAuth2PasswordRequestForm) -> User_Model:
    hashed_password = get_password_hash(user.password)
    user_data = {
        "mail": user.username, 
        "password": hashed_password, 
        "name": user.username, 
        "surname": "User", 
        "rights_admin": False
    }
    result = db.user.insert_one(user_data)
    user_doc = db.user.find_one({"_id": result.inserted_id})
    return User_Model.model_validate(user_doc)

def create_session(user_id_str: str) -> str:
    """Creates a new session record and returns the unique session_token."""
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=SESSION_EXPIRE_MINUTES)
    session_token = str(uuid.uuid4())
    session_data = {
        "user_id": user_id_str,
        "session_token": session_token,
        "expires_at": expires_at
    }
    db.session.insert_one(session_data)
    return session_token

def delete_session(session_token: str):
    """Deletes a session record based on its token."""
    db.session.delete_one({"session_token": session_token})

def get_session_by_token(session_token: str) -> Optional[Session_Model]:
    """Retrieves a valid session record from the database."""
    now = datetime.now(timezone.utc)
    session_doc = db.session.find_one({
        "session_token": session_token,
        "expires_at": {"$gt": now}
    })
    if session_doc:
        return Session_Model.model_validate(session_doc)
    return None

# --- Dependency to get the database connection (Placeholder) ---

# def get_db_connection():
#     """Placeholder for database connection dependency."""
#     return None 

# ----------------------------------------------------
# --- Authentication Dependency ---
# ----------------------------------------------------

bearer_scheme = HTTPBearer(auto_error=False) 

def get_cookie_token(request: Request) -> Optional[str]:
    return request.cookies.get("access_token")

async def get_current_authenticated_user(
    response: Response, 
    # db_conn = Depends(get_db_connection), # Using placeholder
    header_credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
    cookie_token: Optional[str] = Depends(get_cookie_token)
) -> User_Model:
    """
    Unified authentication with conditional cookie renewal.
    """
    token = None
    if header_credentials:
        token = header_credentials.credentials
    elif cookie_token:
        token = cookie_token
    
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated: Missing access token",
            headers={"WWW-Authenticate": "Bearer"},
        )

    session_id: str
    payload: dict
    
    try:
        payload = jwt.decode(token, APP_SECRET_KEY, algorithms=[ALGORITHM])
        session_id = str(payload.get("session_id"))
        if session_id is None:
            raise JWTError("Invalid session ID in token")
    except JWTError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials, token tampered or expired",
            headers={"WWW-Authenticate": "Bearer"},
        )
        
    session_record = get_session_by_token(session_id)

    if session_record is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated: Session either does not exist, has expired, or has been revoked.",
            headers={"WWW-Authenticate": "Bearer"},
        )
        
    # --- COOKIE RENEWAL LOGIC (FOR BROWSER ONLY) ---
    
    now = datetime.now(timezone.utc)
    renewal_threshold = timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES / 2)
    iat_dt = datetime.fromtimestamp(payload.get("iat", 0), tz=timezone.utc) 
    is_renewal_needed = (now - iat_dt) >= renewal_threshold
    
    if is_renewal_needed and cookie_token:
        access_token_data = {"session_id": session_id}
        new_access_token = create_access_token(data=access_token_data)
        cookie_max_age = SESSION_EXPIRE_MINUTES * 60
        
        # Use HTTPS_ENABLED flag to set secure=True conditionally
        response.set_cookie(
            key="access_token",
            value=new_access_token,
            httponly=True,  
            secure=HTTPS_ENABLED, 
            max_age=cookie_max_age, 
            samesite="lax"
        )
        
    user = get_user_by_id(session_record.user_id)

    if user is None:
        # Critical error: session exists but linked user doesn't. Revoke session.
        delete_session(session_record.session_token)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated: User linked to session not found",
            headers={"WWW-Authenticate": "Bearer"},
        )
        
    return user

async def get_optional_user(
    response: Response,
    # We call the existing dependency inside this function
    header_credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
    cookie_token: Optional[str] = Depends(get_cookie_token)
) -> Optional[User_Model]:
    try:
        # Re-use the logic of your main auth function
        user = await get_current_authenticated_user(response, header_credentials, cookie_token)
        return user
    except Exception: 
        # If authentication fails for any reason (expired token, missing header, etc.)
        # we return None so the endpoint can handle the redirect.
        return None

async def get_valid_session_from_header(
    # db_conn = Depends(get_db_connection),
    request: Request,
    header_credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme)
) -> Session_Model:
    """
    Validates a Bearer token for the /api/refresh_token endpoint.
    """
    if header_credentials is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authorization header is missing or malformed.",
            headers={"WWW-Authenticate": "Bearer"},
        )
        
    token = header_credentials.credentials
    
    session_id: str
    try:
        payload = jwt.decode(token, APP_SECRET_KEY, algorithms=[ALGORITHM])
        session_id = str(payload.get("session_id"))
        if session_id == "None": # The original code casts to str, so check against "None" string
            raise JWTError("Invalid session ID in token")
            
    except JWTError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials, token expired, or tampered.",
            headers={"WWW-Authenticate": "Bearer"},
        )
        
    session_record = get_session_by_token(session_id)

    if session_record is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Session either does not exist, has expired, or has been revoked.",
            headers={"WWW-Authenticate": "Bearer"},
        )
        
    return session_record

# Shorthands for common exceptions
def NotFoundError(detail):
    return HTTPException(status_code=404, detail=detail)
def ForbiddenError(detail):
    return HTTPException(status_code=403, detail=detail)
def ConflictError(detail):
    'A lease condition failed (execution taken by another scheduler, lease lost); see mupifDB.api.leases.'
    return HTTPException(status_code=409, detail=detail)


def require_lease(uid: str, x_mupifdb_lease: Optional[str] = Header(default=None)) -> Optional[str]:
    """
    Fencing of writes to execution *uid* (dependency of the endpoints writing to an execution).

    While the execution is held under a lease, the request must name that lease in the header
    ``X-MupifDB-Lease: <weid>:<scheduler_id>:<epoch>``; a scheduler, or a workflow, whose lease was
    taken over cannot overwrite the work of the new holder. Executions not held may be written
    without the header. See :func:`mupifDB.api.leases.checkLease`; a refusal is 409.
    """
    leases.checkLease(db.WorkflowExecutions, uid, x_mupifdb_lease)
    return x_mupifdb_lease


def require_lease_if_given(x_mupifdb_lease: Optional[str] = Header(default=None)) -> Optional[str]:
    """
    Fencing of EDM writes made by a workflow (dependency of the EDM write endpoints).

    EDM objects are not part of an execution record; a workflow writing its outputs sends its lease,
    which names its execution, and the write is refused (409) if that lease is no longer current.
    Requests without the header (users, tools) are not affected.
    """
    if x_mupifdb_lease is not None:
        weid, _, _ = leases.parseLease(x_mupifdb_lease)
        leases.checkLease(db.WorkflowExecutions, weid, x_mupifdb_lease)
    return x_mupifdb_lease

# Transaction support for MongoDB, used to re-validate a record after validation,
# aborting the transaction automatically if it does not validate.
#
# Transactions need to be enabled in the db (via startup setting, plus a short setup through mongosh — see Makefile in the root of the repo)
# but we might avoid them just as well by setting the schema on the collection (mongo has provisions for that) and then
# the validation would (hopefully) happen automatically
#

@contextlib.contextmanager
def db_transaction() -> Iterator[ClientSession|None]:
    if 1:
        # return None as session object, this makes the context no-op
        yield None
    else:
        with client.start_session() as session:
            with session.start_transaction():
                yield session


_PermWhat=Literal['read','child','modify']
_PermOn=Literal['self','parent']
_PermObj=models.GridFSFile_Model|models.MongoObj_Model
T = TypeVar('T')

class Perms(object):
    def __init__(self, db: Database):
        self.db=db
    def has(self, obj: Any, perm: _PermWhat='read', on: _PermOn='self') -> bool:
        'TODO: to be implemented with actual user context'
        return True
    def ensure(self, obj: T, perm:_PermWhat='read', on: _PermOn='self',diag: str|None=None) -> T:
        'Check permissions on the object (read on obj by default) and return it. Raise ForbiddenError if the check fails.'
        if not self.has(obj=obj,perm=perm, on=on):
            raise ForbiddenError(f'Forbidden {perm} access to {"the parent of" if on=="parent" else ""} {obj.__class__.__name__}(){": "+diag if diag else ""}.')
        return obj
    def TODO(*args,**kw): pass
    def filterSelfRead(self,objs: List[T]) -> List[T]: return [obj for obj in objs if self.has(obj,perm='read',on='self')]
    def notRemote(self, request: Request, diag: str):
        import ipaddress
        if request.client is None: raise ForbiddenError('Client address unknown ({diag}).')
        if not ipaddress.ip_address(request.client.host).is_loopback: raise ForbiddenError('Remote access (from {requests.client.host}) forbidden ({diag}).')

perms = Perms(db=db)


tags_metadata = [
    {
        "name": "Authentication",
    },
    {
        "name": "Users",
    },
    {
        "name": "Usecases",
    },
    {
        "name": "Workflows",
    },
    {
        "name": "Executions",
    },
    {
        "name": "IOData",
    },
    {
        "name": "Files",
    },
    {
        "name": "Logs",
    },
    {
        "name": "Stats",
    },
    {
        "name": "Additional",
    },
    {
        "name": "Settings",
    },
    {
        "name": "User Interface",
    },
]

# servers_list = [
#     {
#         "url": "https://test.mupif.org/", 
#         "description": "Test API"
#     },
#     {
#         "url": "https://musicode.mupif.org/", 
#         "description": "MUSICODE API"
#     },
# ]


app = FastAPI(
    openapi_tags=tags_metadata,
    # servers=servers_list,
    redirect_slashes=True,
)


@app.exception_handler(leases.LeaseError)
async def lease_exception_handler(request: fastapi.Request, exc: leases.LeaseError):
    'A write refused by the lease check (fencing, see mupifDB.api.leases.checkLease): 409 Conflict.'
    log.warning(f'{request.method} {request.url.path}: {exc}')
    return fastapi.responses.JSONResponse(content={'detail': str(exc)}, status_code=409)


@app.on_event('startup')
def ensure_lease_indexes():
    'Indexes used by the lease queries (idempotent); a failure is logged, the API still starts.'
    try:
        leases.ensureIndexes(db.WorkflowExecutions, db.Schedulers)
    except Exception:
        log.exception('Could not create the indexes of the lease queries')


@app.exception_handler(fastapi.exceptions.RequestValidationError)
async def validation_exception_handler(request: fastapi.Request, exc: fastapi.exceptions.RequestValidationError):
    exc_str = f'{exc}'.replace('\n', ' ').replace('   ', ' ')
    log.error(f'{request}: {exc_str}')
    content = {'status_code': 422, 'message': exc_str, 'data': None}
    return fastapi.responses.JSONResponse(content=content, status_code=fastapi.status.HTTP_422_UNPROCESSABLE_ENTITY)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

api_router = APIRouter()
base_router = APIRouter()
home_router = APIRouter()
monitor_router = APIRouter()
edm_visualizer_router = APIRouter()


# --------------------------------------------------
# Default
# --------------------------------------------------

@api_router.get("/", include_in_schema=False)
def api_docs_redirect():
    return RedirectResponse(url="/docs")

@base_router.get("/", include_in_schema=False)
def home_redirect():
    return RedirectResponse(url="/home/")


# --------------------------------------------------
# --- AUTHENTICATION ENDPOINTS ---
# --------------------------------------------------

@api_router.post("/login", tags=["Authentication"])
async def login(response: Response, form_data: OAuth2PasswordRequestForm = Depends()):
    user = db_get_user_by_email(form_data.username)
    
    if not user or not verify_password(form_data.password, user.password):
        raise HTTPException(status_code=400, detail="Incorrect username or password")
    
    # MongoDB ObjectId to string
    user_id_str = str(user.id)
    
    session_token = create_session(user_id_str)
    access_token_data = {"session_id": session_token}
    access_token = create_access_token(data=access_token_data)
    cookie_max_age = SESSION_EXPIRE_MINUTES * 60
    
    response.set_cookie(
        key="access_token",
        value=access_token,
        httponly=True,
        secure=HTTPS_ENABLED,
        max_age=cookie_max_age,
        samesite="lax"
    )
    
    return {
        "access_token": access_token, 
        "token_type": "bearer",
        "message": "Login successful",
        "expires_at": (datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)).isoformat()
    }


@api_router.post("/refresh_token", tags=["Authentication"])
async def refresh_token(valid_session: Session_Model = Depends(get_valid_session_from_header)):
    """
    Refreshes the short-lived JWT for non-browser clients (Bearer token usage).
    """
    session_token = valid_session.session_token
    access_token_data = {"session_id": session_token}
    new_access_token = create_access_token(data=access_token_data)
    
    return {
        "access_token": new_access_token,
        "token_type": "bearer",
        "message": "Token refreshed successfully"
    }


@api_router.post("/logout", tags=["Authentication"])
async def logout(response: Response, request: Request):
    
    token = request.cookies.get("access_token") 
    
    if not token:
        auth_header = request.headers.get("Authorization")
        if auth_header and auth_header.startswith("Bearer "):
            token = auth_header.split(" ")[1]
            
    if token:
        try:
            # options={"verify_exp": False} allows decoding of an expired token to get the session_id
            payload = jwt.decode(token, APP_SECRET_KEY, algorithms=[ALGORITHM], options={"verify_exp": False}) 
            session_id = str(payload.get("session_id"))
            if session_id:
                delete_session(session_id)
        except JWTError:
            pass # Ignore JWT errors on logout attempt
    
    # Delete the cookie from the client
    response.delete_cookie(key="access_token")
    return {"message": "Logged out and session revoked"}


@api_router.post("/register", tags=["Authentication"])
async def register_user(user: OAuth2PasswordRequestForm = Depends()):
    db_user = db_get_user_by_email(mail=user.username)
    if db_user:
        raise HTTPException(status_code=400, detail="Username already registered")
    # For a new user, password field is required but not directly used in User_Model.
    # The form_data contains the password needed for create_user.
    return create_user(user=user)


@api_router.get("/current_user", tags=["Authentication"])
async def read_current_user(current_user: User_Model = Depends(get_current_authenticated_user)):
    # Create a dict and remove sensitive data before returning
    user_dict = current_user.model_dump(by_alias=True)
    user_dict['id'] = str(user_dict['_id'])
    user_dict.pop('password', None)
    user_dict.pop('_id', None)
    return user_dict


# --------------------------------------------------
# Users
# --------------------------------------------------

@api_router.get("/users", tags=["Users"], response_model=models.UserCollectionResponse)
def get_users(
    page: int = 1,
    pageSize: int = 20,
    current_user: User_Model = Depends(get_current_authenticated_user)
) -> models.UserCollectionResponse:
    
    if not current_user.rights_admin:
        raise ForbiddenError("Only admin users can access the list of users.")
        
    if page < 1:
        page = 1
    if pageSize < 1:
        pageSize = 20
    filtering = {}
    skip = (page - 1) * pageSize
    
    res = (
        db.user.find(filtering)
        .sort('surname', 1)
        .skip(skip)
        .limit(pageSize)
    )
    
    users = [models.User_Model.model_validate(r) for r in res]
    for user in users:
        user.password = "********"  # Mask password
        
    total_count = db.user.count_documents(filtering)
    
    return models.UserCollectionResponse(
        collection=users,
        pagination = models.Pagination_Model(
            page=page,
            pageSize=pageSize,
            totalCount=total_count
        )
    )

@api_router.get("/users/{user_id}", tags=["Users"], response_model=models.UserEntityResponse)
def get_user(user_id: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.UserEntityResponse:
    if not current_user.rights_admin and str(current_user.id) != user_id:
        raise ForbiddenError("Only admin users or the user themselves can access user details.")
    res = db.user.find_one({"_id": bson.objectid.ObjectId(user_id)})
    if res is None:
        raise NotFoundError(f'User with id={user_id} not found.')
    user = models.User_Model.model_validate(res)
    user.password = "********"  # Mask password
    return models.UserEntityResponse(entity=user)

class UserUpdate(BaseModel):
    password: Optional[str] = None
    # name: Optional[str] = None
    # surname: Optional[str] = None
    # mail: Optional[str] = None

@api_router.patch("/users/{user_id}", tags=["Users"])
def update_user(user_id: str, user_update: UserUpdate, current_user: User_Model = Depends(get_current_authenticated_user)) -> User_Model:
    if not current_user.rights_admin and str(current_user.id) != user_id:
        raise ForbiddenError("Only admin users or the user themselves can update user details.")
    
    update_data = user_update.model_dump(exclude_unset=True)
    
    if 'password' in update_data:
        if update_data['password'] is None:
            del update_data['password']
        if len(update_data['password']) < 6:
            raise HTTPException(status_code=400, detail="Password must be at least 6 characters long.")
        update_data['password'] = get_password_hash(update_data['password'])
    
    updated_user_doc = db.user.find_one_and_update(
        {"_id": bson.objectid.ObjectId(user_id)},
        {"$set": update_data},
        return_document=ReturnDocument.AFTER
    )
    
    if updated_user_doc is None:
        raise NotFoundError(f'User with id={user_id} not found.')
    
    updated_user = User_Model.model_validate(updated_user_doc)
    updated_user.password = "********"  # Mask password
    return updated_user


# --------------------------------------------------
# Usecases
# --------------------------------------------------

@api_router.get("/usecases", tags=["Usecases"], response_model=models.UsecaseCollectionResponse)
def get_usecases(
    page: int = 1,
    pageSize: int = 20,
    current_user: User_Model = Depends(get_current_authenticated_user)
) -> models.UsecaseCollectionResponse:
    if page < 1:
        page = 1
    if pageSize < 1:
        pageSize = 20
    filtering = {}
    skip = (page - 1) * pageSize
    
    res = (
        db.UseCases.find(filtering)
        .sort('_id', 1)
        .skip(skip)
        .limit(pageSize)
    )
    
    total_count = db.UseCases.count_documents(filtering)
    
    return models.UsecaseCollectionResponse(
        collection=perms.filterSelfRead([models.UseCase_Model.model_validate(r) for r in res]),
        pagination = models.Pagination_Model(
            page=page,
            pageSize=pageSize,
            totalCount=total_count
        )
    )


@api_router.get("/usecases/{uid}", tags=["Usecases"], response_model=models.UsecaseEntityResponse)
def get_usecase(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.UsecaseEntityResponse:
    res = db.UseCases.find_one({"ucid": uid})
    if res is None: raise NotFoundError(f'Database reports no workflow with ucid={uid}.')
    return models.UsecaseEntityResponse(entity=perms.ensure(models.UseCase_Model.model_validate(res)))

@api_router.get("/usecases/{uid}/workflows", tags=["Usecases"], response_model=models.WorkflowCollectionResponse)
def get_usecase_workflows(
    uid: str,
    page: int = 1,
    pageSize: int = 20,
    current_user: User_Model = Depends(get_current_authenticated_user)
) -> models.WorkflowCollectionResponse:
    if page < 1:
        page = 1
    if pageSize < 1:
        pageSize = 20
    filtering = {"UseCase": uid}
    skip = (page - 1) * pageSize
    
    res = (
        db.Workflows.find(filtering)
        .sort('_id', 1)
        .skip(skip)
        .limit(pageSize)
    )
    
    total_count = db.Workflows.count_documents(filtering)
    
    return models.WorkflowCollectionResponse(
        collection=perms.filterSelfRead([models.Workflow_Model.model_validate(r) for r in res]),
        pagination = models.Pagination_Model(
            page=page,
            pageSize=pageSize,
            totalCount=total_count
        )
    )


@api_router.post("/usecases", tags=["Usecases"])
def post_usecase(uc: models.UseCase_Model, current_user: User_Model = Depends(get_current_authenticated_user)) -> str:
    perms.ensure(uc,perm='child',on='parent')
    res = db.UseCases.insert_one(uc.model_dump_db())
    return str(res.inserted_id)


# --------------------------------------------------
# Workflows
# --------------------------------------------------

@api_router.get("/workflows", tags=["Workflows"], response_model=models.WorkflowCollectionResponse)
def get_workflows(
    page: int = 1,
    pageSize: int = 20,
    current_user: User_Model = Depends(get_current_authenticated_user)
) -> models.WorkflowCollectionResponse:
    if page < 1:
        page = 1
    if pageSize < 1:
        pageSize = 20
    filtering = {}
    skip = (page - 1) * pageSize
    
    res = (
        db.Workflows.find(filtering)
        .sort('_id', 1) 
        .skip(skip)
        .limit(pageSize)
    )
    
    total_count = db.Workflows.count_documents(filtering)
    
    return models.WorkflowCollectionResponse(
        collection=perms.filterSelfRead([models.Workflow_Model.model_validate(r) for r in res]),
        pagination = models.Pagination_Model(
            page=page,
            pageSize=pageSize,
            totalCount=total_count
        )
    )

def allowed_file(filename):
    return '.' in filename and \
           filename.rsplit('.', 1)[1].lower() in {'py', 'zip', 'txt', 'json', 'xml'}


def insertWorkflowDefinition(*, wid, description, source, useCase, workflowInputs, workflowOutputs, modulename, classname, models_md, EDM_Mapping:List[models.EDMMapping_Model]=[], timeout: int = 0, executionProfiles: list = []):
    """
    Inserts new workflow definition into DB.
    Note there is workflow versioning schema: the current (latest) workflow version are stored in workflows collection.
    The old versions (with the same wid but different version) are stored in workflowsHistory.
    @param wid unique workflow id
    @param description Description
    @param source source URL
    @param useCase useCase ID the workflow belongs to
    @param workflowInputs workflow input metadata (list of dicts)
    @param workflowOutputs workflow output metadata (list of dicts)
    @param modulename
    @param classname
    @param executionProfiles execution profiles from the workflow metadata (requirements on model servers, see mupif.modelplacement)
    """
    return insertWorkflowDefinition_model(
        source=source,
        rec=models.Workflow_Model(
            # dbID=None, # this should not be necessary, but pyright warns about it?
            _id=None,
            wid=wid,
            Description=description,
            UseCase=useCase,
            IOCard=models.Workflow_Model.IOCard_Model(
                Inputs=workflowInputs,
                Outputs=workflowOutputs
            ),
            modulename=modulename,
            classname=classname,
            Models=models_md,
            EDMMapping=EDM_Mapping,
            Timeout=timeout,
            ExecutionProfiles=executionProfiles or []
        )
    )

pydantic.validate_call(validate_return=True)
def insertWorkflowDefinition_model(source: pydantic.FilePath, rec: models.Workflow_Model):
    with open(source, 'rb') as f:
        file_content = f.read()
        filename = os.path.basename(source)

        file_like_object = io.BytesIO(file_content)

        # NOTE: upload_file is not fully defined in the provided code, assuming it exists
        def upload_file(upload_f: UploadFile):
            # Placeholder for actual GridFS file upload logic
            fs = gridfs.GridFS(db)
            file_id = fs.put(upload_f.file, filename=upload_f.filename)
            return file_id

        mock_upload_file = UploadFile(
            filename=filename,
            file=file_like_object,
        )

        # Call the original upload_file function
        gridfs_id = upload_file(mock_upload_file)
        rec.GridFSID = str(gridfs_id) # Ensure GridFSID is stored as string

        # Ensure the BytesIO object is closed
        mock_upload_file.file.close()

    # first check if workflow with wid already exist in workflows

    w_rec = get_workflow_by_version_inside(rec.wid, -1)

    if w_rec is None:
        version = 1
        rec.Version = version
        new_id = insert_workflow(rec)
        return {"id": new_id, "wid": rec.wid}

    # the workflow already exists, need to make a new version
    # clone latest version to History
    log.debug(f'{w_rec=}')
    w_rec.dbID = None  # remove original document id
    # w_rec.id = None # Pydantic model field
    insert_workflow_history(w_rec)
    # update the latest document
    rec.Version = w_rec.Version+1
    res_id = update_workflow(rec).dbID
    # res_id = update_workflow(rec).id # Changed to use .id
    if res_id:
        return {"id": res_id, "wid": rec.wid}
    else:
        print("Update failed")

    return None


@api_router.post("/usecases/{usecaseid}/workflows", tags=["Usecases"])
async def upload_workflow_and_dependencies(
    usecaseid: str,
    workflow_file: UploadFile = File(..., description="The main workflow Python file."),
    additional_files: List[UploadFile] = File([], description="Additional dependency files."),
    current_user: User_Model = Depends(get_current_authenticated_user) # SECURED
):
    """
    Endpoint to upload a main workflow file and multiple additional dependency files.
    """
    if not current_user.rights_admin:
        raise HTTPException(status_code=403, detail="You don't have permission to perform this action.")

    log.info(f"Uploading workflow for usecase: {usecaseid} by user {current_user.mail}")

    new_workflow_id = None
    wid = None
    workflowInputs = None
    workflowOutputs = None
    description = None
    classname = None
    models_md = None
    EDM_Mapping = []
    timeout = 0
    modulename = ""
    zip_filename = "files.zip"

    try:
        with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB_fastapi') as tempDir:
            zip_full_path = os.path.join(tempDir, zip_filename)
            # Ensure the directory exists if tempfile doesn't fully create it (it should)
            os.makedirs(os.path.dirname(zip_full_path), exist_ok=True)

            with zipfile.ZipFile(zip_full_path, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:

                # Process the main workflow file
                log.debug(f"Processing main workflow file: {workflow_file.filename}")

                if workflow_file.filename is None:
                    raise HTTPException(status_code=400, detail="Workflow file must have a filename.")
                
                if workflow_file.filename == '':
                    raise HTTPException(status_code=400, detail="Main workflow file cannot be empty.")

                if not allowed_file(workflow_file.filename) or not workflow_file.filename.endswith('.py'):
                    raise HTTPException(status_code=400, detail=f"File type not allowed for workflow_file: {workflow_file.filename}")

                main_file_path = os.path.join(tempDir, workflow_file.filename)
                with open(main_file_path, "wb") as f:
                    f.write(await workflow_file.read())
                zf.write(main_file_path, arcname=workflow_file.filename)

                log.debug(f"Analyzing workflow file {workflow_file.filename}")
                modulename = workflow_file.filename.replace(".py", "")
                sys.path.append(tempDir) # Add tempDir to sys.path to import the module

                try:
                    moduleImport = importlib.import_module(modulename)

                    classes = [obj.__name__ for name,obj in inspect.getmembers(moduleImport) if inspect.isclass(obj) and obj.__module__ == modulename]

                    if len(classes) == 1:
                        classname = classes[0]
                        workflowClass = getattr(moduleImport, classname)
                        workflow_instance = workflowClass()
                        wid = workflow_instance.getMetadata('ID')
                        meta = workflow_instance.getAllMetadata()
                        workflowInputs = meta.get('Inputs', [])
                        workflowOutputs = meta.get('Outputs', [])
                        description = meta.get('Description', '')
                        models_md = meta.get('Models', [])
                        EDM_Mapping = meta.get('EDMMapping', [])
                        # Timeout, or the deprecated Execution.Timeout (it used to be ignored: no limit)
                        timeout = models.effectiveTimeout(meta)
                        executionProfiles = meta.get('ExecutionProfiles') or []
                    else:
                        log.error(f"File {workflow_file.filename} contains {len(classes)} classes (must be one). Classes: {classes}")
                        raise HTTPException(
                            status_code=400,
                            detail=f"Workflow file '{workflow_file.filename}' must contain exactly one class. Found {len(classes)}."
                        )
                except (ImportError, AttributeError, Exception) as e:
                    log.error(f"Error importing or analyzing workflow file {workflow_file.filename}: {e}")
                    raise HTTPException(
                        status_code=400,
                        detail=f"Error processing workflow file '{workflow_file.filename}': {e}"
                    )
                finally:
                    # Clean up sys.path to prevent conflicts with subsequent imports
                    if tempDir in sys.path:
                        sys.path.remove(tempDir)


                # Process additional files
                for file in additional_files:
                    log.debug(f"Processing additional file: {file.filename}")
                    if file.filename is None:
                        raise HTTPException(status_code=400, detail="Workflow file must have a filename.")
                
                    if file.filename == '':
                        log.debug(f"Skipping empty additional file upload.")
                        continue # Skip empty uploads

                    additional_file_path = os.path.join(tempDir, file.filename)
                    with open(additional_file_path, "wb") as f:
                        f.write(await file.read())
                    zf.write(additional_file_path, arcname=file.filename)


            # After all files are written and zipped, proceed with workflow registration
            if wid is not None and workflowInputs is not None and workflowOutputs is not None and description is not None and classname is not None:
                log.info('Adding workflow to database.')
                new_workflow_id = insertWorkflowDefinition(
                    wid=wid,
                    description=description,
                    source=zip_full_path,
                    useCase=usecaseid,
                    workflowInputs=workflowInputs,
                    workflowOutputs=workflowOutputs,
                    modulename=modulename,
                    classname=classname,
                    models_md=models_md,
                    EDM_Mapping=EDM_Mapping,
                    timeout=timeout,
                    executionProfiles=executionProfiles
                )
            else:
                log.error('Workflow data incomplete. Not adding workflow.')
                raise HTTPException(status_code=400, detail="Incomplete workflow metadata. Cannot register workflow.")

        if new_workflow_id is not None:
            return new_workflow_id

        else:
            raise HTTPException(status_code=500, detail="Failed to register workflow, no ID returned.")

    except HTTPException:
        raise
    except Exception as e:
        log.error(f"An unhandled error occurred during workflow upload: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Internal server error during workflow upload: {e}")


def get_workflow_by_uid_inside(uid: str) -> models.Workflow_Model | None:
    res = db.Workflows.find_one({"_id": bson.objectid.ObjectId(uid)})
    if res is None:
        return None
    return perms.ensure(models.Workflow_Model.model_validate(res))


@api_router.get("/workflows/{uid}", tags=["Workflows"], response_model=models.WorkflowEntityResponse)
def get_workflow(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.WorkflowEntityResponse:
    res = get_workflow_by_uid_inside(uid)
    if res is None:
        raise NotFoundError(f'Database reports no workflow with _id={uid}.')
    return models.WorkflowEntityResponse(entity=res)


@api_router.get("/workflows_by_wid/{workflow_id}", tags=["Workflows"], response_model=models.WorkflowEntityResponse)
def get_workflow_by_wid(workflow_id: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.WorkflowEntityResponse:
    return get_workflow_by_version(workflow_id, -1)


def get_workflow_by_version_inside(workflow_id: str, workflow_version: int) -> models.Workflow_Model | None:
    res = db.Workflows.find_one({"wid": workflow_id})
    if res is None:
        return None
    if workflow_version == -1 or res['Version'] == workflow_version:
        return perms.ensure(models.Workflow_Model.model_validate(res))
    res = db.WorkflowsHistory.find_one({"wid": workflow_id, "Version": workflow_version})
    if res is None:
        return None
    return perms.ensure(models.Workflow_Model.model_validate(res))


@api_router.get("/workflows_by_wid/{workflow_id}/version/{workflow_version}", tags=["Workflows"], response_model=models.WorkflowEntityResponse)
def get_workflow_by_version(workflow_id: str, workflow_version: int, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.WorkflowEntityResponse:
    res = get_workflow_by_version_inside(workflow_id, workflow_version)
    if res is None:
        raise NotFoundError(f'Database reports no workflow with wid={workflow_id} and Version={workflow_version}.')
    return models.WorkflowEntityResponse(entity=res)


@api_router.patch("/workflows", tags=["Workflows"])
def update_workflow(wf: models.Workflow_Model, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.Workflow_Model:
    perms.ensure(wf,perm='modify')
    # don't write the result if the result after the update does not validate
    with db_transaction() as session:
        # PERM: self write
        res = db.Workflows.find_one_and_update({'wid': wf.wid}, {'$set': wf.model_dump_db()}, return_document=ReturnDocument.AFTER, session=session)
        if res is None: raise NotFoundError(f'Workflow with wid={wf.wid} not found for update.')
        return models.Workflow_Model.model_validate(res)


@api_router.post("/workflows", tags=["Workflows"])
def insert_workflow(wf: models.Workflow_Model, current_user: User_Model = Depends(get_current_authenticated_user)) -> str:
    perms.ensure(wf,perm='child',on='parent')
    res = db.Workflows.insert_one(wf.model_dump_db())
    return str(res.inserted_id)


@api_router.post("/workflows_history", tags=["Workflows"])
def insert_workflow_history(wf: models.Workflow_Model, current_user: User_Model = Depends(get_current_authenticated_user)) -> str:
    perms.ensure(wf,perm='child',on='parent')
    res = db.WorkflowsHistory.insert_one(wf.model_dump_db())
    return str(res.inserted_id)


# --------------------------------------------------
# Executions
# --------------------------------------------------

# --------------------------------------------------
# Model packages: the registry of mupif execution servers (see mupif.modelpackage, mupif.executionserver)
# --------------------------------------------------

#: largest model package archive accepted (bytes); packages hold code and lock files, environments
#: are installed by the execution servers
MAX_MODEL_PACKAGE_BYTES = int(os.environ.get('MUPIFDB_MAX_MODEL_PACKAGE_BYTES', str(256 * 2**20)))


def _logDatabaseProblems(database) -> int:
    """
    Check the documents of *database* against the models (:mod:`mupifDB.dbcheck`) and log each problem as an error:
    the API cannot read such documents (requests reading them answer 500, also whole list pages).

    :return: the number of problems
    """
    from mupifDB import dbcheck
    problems = dbcheck.checkDatabase(database)
    for p in problems:
        log.error(f'Database check: {p}: the API cannot read these documents; fix them (see python -m mupifDB.dbcheck)')
    if problems:
        log.error(f'Database check: {len(problems)} problem(s) in database {database.name}')
    else:
        log.info(f'Database check: all documents of database {database.name} validate')
    return len(problems)


@app.on_event('startup')
def start_database_check():
    """
    Check the database against the models in a background thread when the API starts (unless
    ``MUPIFDB_STARTUP_DBCHECK=0``); problems are logged, the API starts anyway (see :func:`_logDatabaseProblems`).

    :return: the thread, or None if the check is turned off
    """
    import threading
    if os.environ.get('MUPIFDB_STARTUP_DBCHECK', '1') == '0':
        return None

    def run():
        try:
            _logDatabaseProblems(db)
        except Exception:
            log.exception('Database check failed')
    th = threading.Thread(target=run, daemon=True, name='dbcheck')
    th.start()
    return th


@app.on_event('startup')
def ensure_model_indexes():
    'Unique (ID, Version) of model packages (idempotent): a version, once published, is never replaced.'
    try:
        db.Models.create_index([('ID', ASCENDING), ('Version', ASCENDING)], unique=True, name='ID_Version')
    except Exception:
        log.exception('Could not create the index of model packages')


def _refuseExcludedMembers(data: bytes) -> None:
    """
    Refuse a package archive with members in the directories execution servers create themselves
    (``mupif.modelpackage.ARCHIVE_EXCLUDE_DIRS``: ``.pixi``, ``.apptainer``, caches). A published
    ``.apptainer/image.sif`` was run by execution servers instead of the verified image of the
    manifest. Checked here too (mupif's ``safeExtract`` does it from mupif 2.4 on), so that the
    registry protects execution servers of any version.

    :raises mupif.modelpackage.ModelPackageError: naming the member
    """
    import io, zipfile
    from pathlib import PurePosixPath
    from mupif import modelpackage as mpk
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            infos = zf.infolist()
    except zipfile.BadZipFile as e:
        raise mpk.ModelPackageError(f'Not a zip archive: {e}') from e
    for info in infos:
        parts = PurePosixPath(info.filename.replace('\\', '/')).parts
        dirs = parts if info.is_dir() else parts[:-1]
        if (excluded := set(dirs) & mpk.ARCHIVE_EXCLUDE_DIRS):
            raise mpk.ModelPackageError(f'Member {info.filename!r} is in an excluded directory ({", ".join(sorted(excluded))}): '
                                        f'such directories are created by the execution server, never taken from the package')


def _modelPackageRecords(modelID: str | None = None) -> List[models.ModelPackage_Model]:
    'Records of the model packages (of one model ID), sorted by ID and version (the latest last).'
    from mupif.modelpackage import versionKey
    recs = [models.ModelPackage_Model.model_validate(r) for r in db.Models.find({'ID': modelID} if modelID else {})]
    recs.sort(key=lambda r: (r.ID, versionKey(r.Version)))
    return perms.filterSelfRead(recs)


@api_router.post("/models", tags=["Models"], response_model=models.ModelPackage_Model)
async def publish_model_package(
    package: UploadFile = File(..., description="The model package: a zip archive with mupif-model.toml at its top level (see mupif.modelpackage)."),
    current_user: User_Model = Depends(get_current_authenticated_user),
):
    """
    Publish a model package (administrators only: execution servers run what is published).

    The archive is checked as execution servers will unpack it (manifest valid, no unsafe paths or
    links); no code of it is imported here. Its digest (sha256) is recorded; servers verify every
    download against it. A version published before is refused (409): versions are immutable.
    """
    from mupif import modelpackage as mpk
    if not current_user.rights_admin:
        raise HTTPException(status_code=403, detail="You don't have permission to perform this action.")
    data = await package.read()
    if len(data) > MAX_MODEL_PACKAGE_BYTES:
        raise HTTPException(status_code=413, detail=f'Model package too large ({len(data)} bytes, at most {MAX_MODEL_PACKAGE_BYTES}).')
    try:
        _refuseExcludedMembers(data)
        with tempfile.TemporaryDirectory(prefix='mupifDB_model_') as tmp:
            manifest = mpk.safeExtract(data, tmp)
    except mpk.ModelPackageError as e:
        raise HTTPException(status_code=400, detail=f'Invalid model package: {e}')
    if manifest.Version == 'latest':
        raise HTTPException(status_code=400, detail='"latest" is not a valid version (it selects the latest version).')
    if db.Models.find_one({'ID': manifest.ID, 'Version': manifest.Version}) is not None:
        raise HTTPException(status_code=409, detail=f'Model package {manifest.key()} is published already; publish a new version.')
    digest = mpk.digest(data)
    fileName = f'{manifest.ID}-{manifest.Version}.zip'
    fs = gridfs.GridFS(db)
    gridfsId = fs.put(data, filename=fileName, metadata={'modelPackage': manifest.key(), 'digest': digest})
    rec = models.ModelPackage_Model(
        ID=manifest.ID, Version=manifest.Version, Entrypoint=manifest.Entrypoint,
        Runtime=models.ModelPackage_Model.Runtime_Model.model_validate(manifest.Runtime.model_dump()),
        RequiresHost=manifest.RequiresHost, Description=manifest.Description,
        Digest=digest, GridFSID=str(gridfsId), FileName=fileName, Size=len(data),
        Publisher=current_user.mail, PublishedDate=datetime.now(timezone.utc),
    )
    try:
        res = db.Models.insert_one(rec.model_dump_db())
    except pymongo.errors.DuplicateKeyError:
        # published by someone else between the check and the insert
        fs.delete(gridfsId)
        raise HTTPException(status_code=409, detail=f'Model package {manifest.key()} is published already; publish a new version.')
    log.info(f'Model package {manifest.key()} ({digest}, {len(data)} bytes) published by {current_user.mail}')
    return models.ModelPackage_Model.model_validate(db.Models.find_one({'_id': res.inserted_id}))


@api_router.get("/models", tags=["Models"], response_model=List[models.ModelPackage_Model])
def get_model_packages(id: Optional[str] = None, current_user: User_Model = Depends(get_current_authenticated_user)):
    'Published model packages (of the model *id*, if given), sorted by ID and version.'
    return _modelPackageRecords(id)


@api_router.get("/models/{model_id}", tags=["Models"], response_model=List[models.ModelPackage_Model])
def get_model_package_versions(model_id: str, current_user: User_Model = Depends(get_current_authenticated_user)):
    'All published versions of a model package, the latest last; 404 if there is none.'
    recs = _modelPackageRecords(model_id)
    if not recs:
        raise HTTPException(status_code=404, detail=f'No model package {model_id}.')
    return recs


@api_router.get("/models/{model_id}/versions/{version}", tags=["Models"], response_model=models.ModelPackage_Model)
def get_model_package(model_id: str, version: str, current_user: User_Model = Depends(get_current_authenticated_user)):
    """
    One model package: the given version, or the latest one for *version* ``latest`` (latest by
    mupif.modelpackage.versionKey: ``1.10`` after ``1.9``). Execution servers resolve model IDs here.
    """
    recs = _modelPackageRecords(model_id)
    if version != 'latest':
        recs = [r for r in recs if r.Version == version]
    if not recs:
        raise HTTPException(status_code=404, detail=f'No model package {model_id}' + ('' if version == 'latest' else f'@{version}') + '.')
    return recs[-1]


@api_router.get("/executions", tags=["Executions"], response_model=models.ExecutionCollectionResponse)
def get_executions(
    status: str = "",
    workflow_version: int = 0,
    workflow_id: str = "",
    num_limit: Optional[int] = None,  # Deprecated attribute: maximum number of items to return
    label: str = "",
    page: int = 1,
    pageSize: int = 20,
    sort: Literal['CreatedDate', '-CreatedDate', 'SubmittedDate', '-SubmittedDate'] = '-CreatedDate',
    ready: bool = False,
    current_user: User_Model = Depends(get_current_authenticated_user)
) -> models.ExecutionCollectionResponse:
    """
    List executions, optionally filtered, one page at a time.

    *sort* names the field to order by, ascending, or descending with a leading ``-``. The default
    (newest created first) suits listings for users; the scheduler takes pending executions oldest
    submitted first (``SubmittedDate``), so that old executions are not starved by newer ones.

    *ready*: only pending executions which may be claimed now (their retry delay ``NotBefore``
    passed); used by the schedulers.
    """

    if page < 1:
        page = 1
    if pageSize < 1:
        pageSize = 20

    if num_limit is not None:
        log.warning("The 'num_limit' parameter is deprecated. Please use 'pageSize' instead.")
        pageSize = num_limit
    
    output = []
    filtering = {}
    if status:
        filtering["Status"] = status
    if workflow_version:
        filtering["WorkflowVersion"] = workflow_version
    if workflow_id:
        filtering["WorkflowID"] = workflow_id
    if label:
        filtering["label"] = label
    if ready:
        filtering.update(leases.readyFilter())
    
    skip = (page - 1) * pageSize
    
    res = (
        db.WorkflowExecutions.find(filtering)
        .sort(sort.lstrip('-'), -1 if sort.startswith('-') else 1)
        .skip(skip)
        .limit(pageSize)
    )
    
    return models.ExecutionCollectionResponse(
        collection=perms.filterSelfRead([models.WorkflowExecution_Model.model_validate(r) for r in res]),
        pagination = models.Pagination_Model(
            page=page,
            pageSize=pageSize,
            totalCount=db.WorkflowExecutions.count_documents(filtering)
        )
    )

def get_execution_base(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.ExecutionEntityResponse:
    res = db.WorkflowExecutions.find_one({"_id": bson.objectid.ObjectId(uid)})
    if res is None: raise NotFoundError(f'Database reports no execution with uid={uid}.')
    return models.ExecutionEntityResponse(entity=perms.ensure(models.WorkflowExecution_Model.model_validate(res)))

def get_execution_with_inputs(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.ExecutionEntityResponse:
    res = db.WorkflowExecutions.find_one({"_id": bson.objectid.ObjectId(uid)})
    if res is None:
        raise NotFoundError(f'Database reports no execution with uid={uid}.')
    inputsId = res.get('Inputs', None)
    outputsId = res.get('Outputs', None)
    if inputsId is not None:
        try:
            res_io = db.IOData.find_one({'_id': bson.objectid.ObjectId(inputsId)})
            if res_io is not None:
                res['InputsData'] = models.IODataRecord_Model.model_validate(res_io).DataSet
        except Exception as e:
            print(e)
    if outputsId is not None:
        try:
            res_io = db.IOData.find_one({'_id': bson.objectid.ObjectId(outputsId)})
            if res_io is not None:
                res['OutputsData'] = models.IODataRecord_Model.model_validate(res_io).DataSet
        except Exception as e:
            print(e)
    return models.ExecutionEntityResponse(entity=perms.ensure(models.WorkflowExecution_Model.model_validate(res)))

@api_router.get("/executions/{uid}", tags=["Executions"], response_model=models.ExecutionEntityResponse)
def get_execution(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.ExecutionEntityResponse:
    res = db.WorkflowExecutions.find_one({"_id": bson.objectid.ObjectId(uid)})
    if res is None:
        raise NotFoundError(f'Database reports no execution with uid={uid}.')
    inputsId = res.get('Inputs', None)
    outputsId = res.get('Outputs', None)
    if res.get('workflow', None) is None:
        try:
            w = get_workflow_by_version(res['WorkflowID'], res['WorkflowVersion'], current_user=current_user).entity
            if w is not None:
                res['workflow'] = w.dbID
        except Exception as e:
            print(e)
    if inputsId is not None:
        try:
            res_io = db.IOData.find_one({'_id': bson.objectid.ObjectId(inputsId)})
            if res_io is not None:
                res['InputsData'] = models.IODataRecord_Model.model_validate(res_io).DataSet
                for item in res['InputsData']:
                    if item.EDMPath:
                        target_name = item.EDMPath.split('.')[0]
                        edmRecord = next((m for m in res['EDMMapping'] if m['Name'] == target_name), None)
                        item.edmEntityId = edmRecord['id'] if edmRecord else None
                        item.edmEntityType = edmRecord['EDMEntity'] if edmRecord else None
                        item.edmEntityDatabase = edmRecord['DBName'] if edmRecord else None
        except Exception as e:
            print(e)
    if outputsId is not None:
        try:
            res_io = db.IOData.find_one({'_id': bson.objectid.ObjectId(outputsId)})
            if res_io is not None:
                res['OutputsData'] = models.IODataRecord_Model.model_validate(res_io).DataSet
                for item in res['OutputsData']:
                    if item.EDMPath:
                        target_name = item.EDMPath.split('.')[0]
                        edmRecord = next((m for m in res['EDMMapping'] if m['Name'] == target_name), None)
                        item.edmEntityId = edmRecord['id'] if edmRecord else None
                        item.edmEntityType = edmRecord['EDMEntity'] if edmRecord else None
                        item.edmEntityDatabase = edmRecord['DBName'] if edmRecord else None
        except Exception as e:
            print(e)
    # execLog = res.get('ExecutionLog', None)
    # if outputsId is not None:
    #     try:
    #         res_io = db.IOData.find_one({'_id': bson.objectid.ObjectId(execLog)})
    #         if res_io is not None:
    #             res['Log'] = models.IODataRecord_Model.model_validate(res_io).DataSet
    #     except Exception as e:
    #         print(e)
    if res['Status'] == 'Created':
        try:
            res['canBeSubmitted'] = check_execution_inputs(uid, current_user=current_user)
        except Exception as e:
            print(e)
            res['canBeSubmitted'] = False
    return models.ExecutionEntityResponse(entity=perms.ensure(models.WorkflowExecution_Model.model_validate(res)))

# FIXME: how is this different from get_execution??
@api_router.get("/edm_execution/{uid}", tags=["Executions"], response_model=models.ExecutionEntityResponse)
def get_edm_execution_uid(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.ExecutionEntityResponse:
    return get_execution(uid, current_user=current_user)

@api_router.get("/edm_execution/{uid}/{entity}/{iotype}", tags=["Executions"])
def get_edm_execution_uid_entity_iotype(uid: str, entity: str, iotype: Literal['input','output'], current_user: User_Model = Depends(get_current_authenticated_user)) -> List[str]:
    obj = get_edm_execution_uid(uid, current_user=current_user).entity # handles perms
    for m in obj.EDMMapping:
        # roots created by the execution (createFrom, createNew) are its outputs
        T = 'output' if m.isOutput() else 'input'
        if T == iotype and m.EDMEntity==entity:
            if m.id is not None: return [m.id]
            elif m.ids is not None: return m.ids
            else: return []
    return []


@api_router.post("/executions/create", tags=["Executions"], response_model=models.CreateNewExecutionEntityResponse)
def create_execution(wec: models.WorkflowExecutionCreate_Model, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.CreateNewExecutionEntityResponse:
    perms.TODO(wec)

    wdoc = get_workflow_by_version(workflow_id=wec.wid, workflow_version=wec.version, current_user=current_user).entity
    # the execution profile must exist; negative is the default profile (every workflow has it)
    if wec.ExecutionProfileIndex >= len(wdoc.ExecutionProfiles):
        raise HTTPException(status_code=422, detail=f'Execution profile #{wec.ExecutionProfileIndex} requested, but workflow {wec.wid} version {wdoc.Version} has {len(wdoc.ExecutionProfiles)} execution profile(s).')

    @pydantic.validate_call(validate_return=True)
    def createIODataSet(workflowDoc: models.Workflow_Model, type: Literal['Inputs','Outputs'], no_edm=False):
        IOCard = workflowDoc.IOCard
        data: list[models.IODataRecordItem_Model] = []
        # loop over workflow inputs or outputs
        for io in {'Inputs':IOCard.Inputs,'Outputs':IOCard.Outputs}[type]:  # type: ignore 
            objids=([io.ObjID] if isinstance(io.ObjID,str) else (io.ObjID if io.ObjID is not None else []))
            for objid in objids:
                data.append(
                    models.IODataRecordItem_Model.model_validate(
                        # upcast to common base class (InputOutputBase_Model), filtering only inherited keys
                        dict([(k,v) for k,v in io.model_dump().items() if k in models.InputOutputBase_Model.model_fields.keys()])
                        |
                        dict(Compulsory=io.Compulsory if type=='Inputs' else False)
                    )
                )
        rec_id = insert_execution_iodata(
            data=models.IODataRecord_Model(_id=None, Type=type, DataSet=data),
            current_user=current_user
        )
        return rec_id

    inputsId = createIODataSet(workflowDoc=wdoc, type='Inputs', no_edm=wec.no_edm)
    outputsId = createIODataSet(workflowDoc=wdoc, type='Outputs', no_edm=wec.no_edm)

    ex = models.WorkflowExecution_Model(
        _id=None,
        workflow=wdoc.dbID,
        WorkflowID=wec.wid,
        WorkflowVersion=wdoc.Version,
        RequestedBy=current_user.mail,
        CreatedDate=datetime.now(),
        Inputs=inputsId,
        Outputs=outputsId,
        EDMMapping=([] if wec.no_edm else wdoc.EDMMapping),
        ExecutionProfileIndex=max(-1, wec.ExecutionProfileIndex),
    )
    return insert_execution(data=ex, current_user=current_user)


@api_router.post("/executions", tags=["Executions"])
def insert_execution(data: models.WorkflowExecution_Model, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.CreateNewExecutionEntityResponse:
    perms.ensure(data,perm='child',on='parent')
    res = db.WorkflowExecutions.insert_one(data.model_dump_db())
    entity = get_execution(str(res.inserted_id), current_user=current_user).entity
    return models.CreateNewExecutionEntityResponse(
        entity=entity,
        inserted_id=str(res.inserted_id)
    )

@api_router.get("/executions/{uid}/inputs", tags=["Executions"])
def get_execution_inputs(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> List[models.IODataRecordItem_Model]:
    ex = get_execution(uid, current_user=current_user).entity # checks perms already
    if ex.Inputs: 
        res = db.IOData.find_one({'_id': bson.objectid.ObjectId(ex.Inputs)})
        if res is None:
            raise NotFoundError(f'Database reports no IOData with uid={ex.Inputs}.')
        return models.IODataRecord_Model.model_validate(res).DataSet
    return []


@api_router.get("/executions/{uid}/outputs", tags=["Executions"])
def get_execution_outputs(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> List[models.IODataRecordItem_Model]:
    ex = get_execution(uid, current_user=current_user).entity # checks perms already
    if ex.Outputs:
        res = db.IOData.find_one({'_id': bson.objectid.ObjectId(ex.Outputs)})
        if res is None:
            raise NotFoundError(f'Database reports no IOData with uid={ex.Outputs}.')
        return models.IODataRecord_Model.model_validate(res).DataSet
    return []


@api_router.get("/executions/{uid}/inputs_with_edm", tags=["Executions"])
def get_execution_inputs_with_edm(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.ExecutionInputsCollectionResponse:
    ex = get_execution(uid, current_user=current_user).entity # checks perms already
    if ex.Inputs: 
        res = db.IOData.find_one({'_id': bson.objectid.ObjectId(ex.Inputs)})
        if res is None:
            raise NotFoundError(f'Database reports no IOData with uid={ex.Inputs}.')
        
        data = models.IODataRecord_Model.model_validate(res).DataSet
        for item in data:
            if item.EDMPath is not None:
                try:
                    splitted = item.EDMPath.split('.', 1)
                    base_object_name = splitted[0]
                    object_path = splitted[1]

                    # find base object info
                    info = None
                    for i in ex.EDMMapping:
                        if i.Name == base_object_name:
                            info = i

                    if info is not None and info.id:
                        item.edmEntityId = info.id if info else None
                        item.edmEntityType = info.EDMEntity if info else None
                        item.edmEntityDatabase = info.DBName if info else None

                    # get the desired object
                    if info is not None:
                        if info.id is not None:
                            edm_data = dms_api_path_get(
                                db=info.DBName,
                                type=info.EDMEntity,
                                id=info.id,
                                path=object_path,
                            )

                            if edm_data is not None:
                                if item.Type == 'mupif.Property':
                                    obj = edm.getEDMPropertyInstance(edm_data=edm_data, data_id=item.Type_ID, value_type=item.ValueType)
                                    item.Object = obj.to_db_dict()

                                if item.Type == 'mupif.String':
                                    obj = edm.getEDMStringInstance(edm_data=edm_data, data_id=item.Type_ID, value_type=item.ValueType)
                                    item.Object = obj.to_db_dict()

                except Exception as e:
                    print(e)
        return models.ExecutionInputsCollectionResponse(
            collection=data,
        )
    return models.ExecutionInputsCollectionResponse(
        collection=[],
    )


@api_router.get("/executions/{uid}/outputs_with_edm", tags=["Executions"])
def get_execution_outputs_with_edm(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.ExecutionOutputsCollectionResponse:
    ex = get_execution(uid, current_user=current_user).entity # checks perms already
    if ex.Outputs:
        res = db.IOData.find_one({'_id': bson.objectid.ObjectId(ex.Outputs)})
        if res is None:
            raise NotFoundError(f'Database reports no IOData with uid={ex.Outputs}.')
        
        data = models.IODataRecord_Model.model_validate(res).DataSet
        
        for item in data:
            if item.EDMPath is not None:
                try:
                    # Split path to separate base object name from the internal object path
                    splitted = item.EDMPath.split('.', 1)
                    base_object_name = splitted[0]
                    object_path = splitted[1]

                    # Find base object info in EDMMapping
                    info = None
                    for i in ex.EDMMapping:
                        if i.Name == base_object_name:
                            info = i

                    if info is not None and info.id:
                        item.edmEntityId = info.id if info else None
                        item.edmEntityType = info.EDMEntity if info else None
                        item.edmEntityDatabase = info.DBName if info else None

                    # If mapping exists and has a valid ID, fetch the data from DMS
                    if info is not None and info.id is not None:
                        edm_data = dms_api_path_get(
                            db=info.DBName,
                            type=info.EDMEntity,
                            id=info.id,
                            path=object_path
                        )

                        if edm_data is not None:
                            # Handle Property types
                            if item.Type == 'mupif.Property':
                                obj = edm.getEDMPropertyInstance(
                                    edm_data=edm_data, 
                                    data_id=item.Type_ID, 
                                    value_type=item.ValueType
                                )
                                item.Object = obj.to_db_dict()

                            # Handle String types
                            if item.Type == 'mupif.String':
                                obj = edm.getEDMStringInstance(
                                    edm_data=edm_data, 
                                    data_id=item.Type_ID, 
                                    value_type=item.ValueType
                                )
                                item.Object = obj.to_db_dict()

                except Exception as e:
                    # In a production environment, consider using a proper logger
                    print(f"Error resolving output EDMPath: {e}")
                    
        return models.ExecutionOutputsCollectionResponse(
            collection=data,
        )
    return models.ExecutionOutputsCollectionResponse(
        collection=[],
    )


@api_router.get("/executions/{uid}/livelog/{num}", tags=["Executions"])
def get_execution_livelog(uid: str, num: int, current_user: User_Model = Depends(get_current_authenticated_user)) -> List[str]:
    """
    Return the last log lines of a running execution, read from its logger (``loggerURI``, a
    :class:`mupif.pyrolog.PyroLogReceiver`).

    The logger answers with dictionaries of plain values (:func:`mupif.pyrolog.recordToDict`), which are rebuilt into
    records and formatted here; they are never unpickled, as whatever listens at ``loggerURI`` need not be trusted.

    :param uid: execution ID
    :param num: number of lines
    :return: formatted log lines, oldest first; empty if the execution has no logger
    :raises ValueError: the logger's answer is not a list of such dictionaries (e.g. a pickle, as sent by mupif
        before 2.4)
    """
    ex = get_execution(uid, current_user=current_user).entity
    if ex.loggerURI is not None:
        import Pyro5.api
        fmt=logging.Formatter(fmt='%(asctime)s %(levelname)s %(filename)s:%(lineno)s %(message)s')
        proxy=Pyro5.api.Proxy(ex.loggerURI)
        proxy._pyroTimeout=5
        ll=proxy.tail(num,raw=True)
        if not isinstance(ll, list):
            raise ValueError(f'Logger of execution {uid} sent {type(ll).__name__}, not a list of log records (pickled records, sent by mupif before 2.4, are refused).')
        return [fmt.format(mp.pyrolog.recordFromDict(d)) for d in ll]
    # perhaps raise exception instead?
    return []


def get_execution_io_item(uid: str, name, obj_id: str, inputs: bool, current_user: User_Model) -> models.IODataRecordItem_Model:
    ex = get_execution(uid, current_user=current_user).entity
    data_id = ex.Inputs if inputs else ex.Outputs
    res = db.IOData.find_one({'_id': bson.objectid.ObjectId(data_id)})
    if res is None: raise NotFoundError(f'Database reports no IOData with uid={data_id}.')

    data = models.IODataRecord_Model.model_validate(res)
    for elem in data.DataSet:
        if elem.Name == name and elem.ObjID == obj_id:
            return elem
    raise NotFoundError(f'Execution weid={uid}, {"inputs" if inputs else "outputs"}: no element with name="{name}" & obj_id="{obj_id}".')


@api_router.get("/executions/{uid}/input_item/{name}/{obj_id}", tags=["Executions"])
def get_execution_input_item(uid: str, name: str, obj_id: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.IODataRecordItem_Model:
    return get_execution_io_item(uid, name, obj_id, inputs=True, current_user=current_user)


@api_router.get("/executions/{uid}/output_item/{name}/{obj_id}", tags=["Executions"])
def get_execution_output_item(uid: str, name: str, obj_id: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.IODataRecordItem_Model:
    return get_execution_io_item(uid, name, obj_id, inputs=False, current_user=current_user)


@api_router.get("/executions/{uid}/input_item/{name}", tags=["Executions"], include_in_schema=False)
@api_router.get("/executions/{uid}/input_item/{name}/", tags=["Executions"], include_in_schema=False)
@api_router.get("/executions/{uid}/input_item/{name}//", tags=["Executions"], include_in_schema=False)
def _get_execution_input_item(uid: str, name: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.IODataRecordItem_Model:
    return get_execution_io_item(uid, name, '', inputs=True, current_user=current_user)


@api_router.get("/executions/{uid}/output_item/{name}", tags=["Executions"], include_in_schema=False)
@api_router.get("/executions/{uid}/output_item/{name}/", tags=["Executions"], include_in_schema=False)
@api_router.get("/executions/{uid}/output_item/{name}//", tags=["Executions"], include_in_schema=False)
def _get_execution_output_item(uid: str, name: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.IODataRecordItem_Model:
    return get_execution_io_item(uid, name, '', inputs=False, current_user=current_user)



class M_IODataSetContainer(BaseModel):
    link: typing.Optional[dict] = None
    object: typing.Optional[dict] = None

# FIXME: validation
def set_execution_io_item(uid: str, name: str, obj_id: str, inputs: bool, data_container: M_IODataSetContainer, current_user: User_Model):
    we = get_execution(uid, current_user=current_user).entity
    perms.ensure(we,perm='modify',on='self')
    if (we.Status == 'Created' and inputs==True) or (we.Status == 'Running' and inputs==False):
        with db_transaction() as session:
            _id=we.Inputs if inputs else we.Outputs
            id_condition = {'_id': bson.objectid.ObjectId(_id)}
            if data_container.link is not None and inputs==True:
                rec = db.IOData.find_one_and_update(id_condition, {'$set': {"DataSet.$[r].Link": data_container.link}}, array_filters=[{"r.Name": name, "r.ObjID": str(obj_id)}], return_document=ReturnDocument.AFTER, session=session)
            elif data_container.object is not None:
                rec = db.IOData.find_one_and_update(id_condition, {'$set': {"DataSet.$[r].Object": data_container.object}}, array_filters=[{"r.Name": name, "r.ObjID": str(obj_id)}], return_document=ReturnDocument.AFTER, session=session)
            else: return False # raise exception??
            if rec is None: raise NotFoundError(f'Database reports no IOData with {_id=}.')
            models.IODataRecord_Model.model_validate(rec)  # if not validated, transaction is aborted
            return True
    return False


@api_router.patch("/executions/{uid}/input_item/{name}/{obj_id}", tags=["Executions"])
def set_execution_input_item(uid: str, name: str, obj_id: str, data: M_IODataSetContainer, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)):
    return set_execution_io_item(uid, name, obj_id, True, data, current_user)


@api_router.patch("/executions/{uid}/output_item/{name}/{obj_id}", tags=["Executions"])
def set_execution_output_item(uid: str, name: str, obj_id: str, data: M_IODataSetContainer, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)):
    return set_execution_io_item(uid, name, obj_id, False, data, current_user)


@api_router.patch("/executions/{uid}/input_item/{name}", tags=["Executions"], include_in_schema=False)
@api_router.patch("/executions/{uid}/input_item/{name}/", tags=["Executions"], include_in_schema=False)
@api_router.patch("/executions/{uid}/input_item/{name}//", tags=["Executions"], include_in_schema=False)
def _set_execution_input_item(uid: str, name: str, data: M_IODataSetContainer, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)):
    return set_execution_io_item(uid, name, '', True, data, current_user)


@api_router.patch("/executions/{uid}/output_item/{name}", tags=["Executions"], include_in_schema=False)
@api_router.patch("/executions/{uid}/output_item/{name}/", tags=["Executions"], include_in_schema=False)
@api_router.patch("/executions/{uid}/output_item/{name}//", tags=["Executions"], include_in_schema=False)
def _set_execution_output_item(uid: str, name: str, data: M_IODataSetContainer, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)):
    return set_execution_io_item(uid, name, '', False, data, current_user)


def ObjIDIsIterable(val):
    try:
        a = val[0]
        if not isinstance(val, str):
            return True
    except:
        return False

def checkInput(execution, name, obj_id, object_type, data_id, edm_path=None, edm_base_objects=[]):
    inp_record = None
    for elem in execution.InputsData:
        if elem.Name == name and elem.ObjID == obj_id:
            inp_record = elem

    if edm_path is not None:
        splitted = edm_path.split('.', 1)
        base_object_name = splitted[0]
        object_path = splitted[1]

        # find base object info
        info = None
        for i in edm_base_objects:
            if i.Name == base_object_name:
                info = i

        # get the desired object
        if info is not None:
            if info.id is not None:
                edm_data = dms_api_path_get(
                    db=info.DBName,
                    type=info.EDMEntity,
                    id=info.id,
                    path=object_path,
                    # current_user=current_user
                )
                if edm_data is not None:
                    if object_type == 'mupif.Property':
                        if edm_data.get('value', None) is not None:
                            return True
                    if object_type == 'mupif.String':
                        if edm_data.get('value', None) is not None:
                            return True
                    if object_type == 'mupif.PyroFile':
                        if edm_data.get('FileID', None) is not None:
                            return True
                    if object_type == 'mupif.TemporalProperty':
                        if edm_data.get('value', None) is not None:
                            return True
        return False

    else:
        if inp_record is not None:
            # check value from database record
            if object_type == 'mupif.Property':
                # FIXME: mismatch between mupif and mupifDBs models here?
                file_id = inp_record.Object.get('FileID',None)
                if file_id is None:
                    # property from dict
                    try:
                        prop = mp.ConstantProperty.from_db_dict(inp_record.Object)
                        return True
                    except:
                        return False
                else:
                    # now just a formal check, actual file loading will not be done here
                    return True

                    # # property from hdf5 file
                    # pfile, fn = client.getBinaryFileByID(file_id)
                    # with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                    #     full_path = tempDir + "/file.h5"
                    #     f = open(full_path, 'wb')
                    #     f.write(pfile)
                    #     f.close()
                    #     try:
                    #         prop = mp.ConstantProperty.loadHdf5(full_path)
                    #         return True
                    #     except:
                    #         return False

            elif object_type == 'mupif.String':
                # property from dict
                try:
                    prop = mp.String.from_db_dict(inp_record.Object)
                    return True
                except:
                    return False

            elif object_type == 'mupif.PyroFile':
                file_id = inp_record.Object.get('FileID', None)
                if file_id is not None:
                    # now just a formal check, actual file loading will not be done here
                    return True

            elif object_type == 'mupif.HeavyStruct':
                file_id = inp_record.Object.get('FileID', None)
                if file_id is not None:
                    # now just a formal check, actual file loading will not be done here
                    return True
                
                    # # load from hdf5 file
                    # pfile, fn = client.getBinaryFileByID(file_id)
                    # with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
                    #     full_path = tempDir + "/file.h5"
                    #     f = open(full_path, 'wb')
                    #     f.write(pfile)
                    #     f.close()
                    #     try:
                    #         hs = mp.HeavyStruct(h5path=full_path, mode='readonly', id=mp.DataID[data_id])
                    #         return True
                    #     except:
                    #         return False
    return False

@api_router.get("/executions/{uid}/check_inputs", tags=["Executions"], response_model=bool)
def check_execution_inputs(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> bool:
    execution = get_execution_with_inputs(uid, current_user=current_user).entity
    workflow = get_workflow_by_version_inside(execution.WorkflowID, execution.WorkflowVersion)
    if workflow is None:
        raise RuntimeError('Workflow for execution not found.')
    workflow_input_templates = workflow.IOCard.Inputs
    execution_inputs = execution.InputsData
    if execution_inputs is None:
        raise RuntimeError('Execution inputs data not found.')

    for input_template in execution_inputs:
        name = input_template.Name
        object_type = input_template.Type
        valueType = input_template.ValueType
        data_id = input_template.TypeID
        # try to get raw PID from typeID
        match = re.search(r'\w+\Z', data_id)
        if match:
            data_id = match.group()

        objID = input_template.ObjID
        compulsory = input_template.Compulsory
        if compulsory:
            if not ObjIDIsIterable(objID):
                objID = [objID]

            if isinstance(objID, list) or isinstance(objID, tuple):
                for oid in objID:
                    if checkInput(
                        execution=execution,
                        name=name,
                        obj_id=oid,
                        data_id=data_id,
                        object_type=object_type,
                        edm_path=input_template.EDMPath,
                        edm_base_objects=execution.EDMMapping,
                    ) is False:
                        return False

    return True

class M_ModifyExecutionOntoBaseObjectID(BaseModel):
    name: str
    value: str

@api_router.patch("/executions/{uid}/set_onto_base_object_id", tags=["Executions"], response_model=models.ExecutionEntityResponse)
def modify_execution_id(uid: str, data: M_ModifyExecutionOntoBaseObjectID, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)) -> models.ExecutionEntityResponse:
    perms.TODO()
    with db_transaction() as session:
        rec=db.WorkflowExecutions.find_one_and_update({'_id': bson.objectid.ObjectId(uid), "EDMMapping.Name": data.name}, {"$set": {"EDMMapping.$.id": data.value}}, return_document=ReturnDocument.AFTER, session=session)
        if rec is None: raise NotFoundError(f'Execution with uid={uid} or EDM mapping with name={data.name} not found.')
        models.WorkflowExecution_Model.model_validate(rec)
    return get_execution(uid, current_user=current_user)

class M_ModifyExecutionOntoBaseObjectIDMultiple(BaseModel):
    data: list[dict]

@api_router.patch("/executions/{uid}/set_onto_base_object_id_multiple", tags=["Executions"])
def modify_execution_id_multiple(uid: str, data: List[M_ModifyExecutionOntoBaseObjectID], current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)):
    for d in data: modify_execution_id(uid,d, current_user=current_user)
    return get_execution(uid, current_user=current_user)

class M_ModifyExecutionOntoBaseObjectIDs(BaseModel):
    name: str
    value: list[str]

@api_router.patch("/executions/{uid}/set_onto_base_object_ids", tags=["Executions"])
def modify_execution_ids(uid: str, data: M_ModifyExecutionOntoBaseObjectIDs, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)):
    with db_transaction() as session:
        rec=db.WorkflowExecutions.find_one_and_update({'_id': bson.objectid.ObjectId(uid), "EDMMapping.Name": data.name}, {"$set": {"EDMMapping.$.ids": data.value}}, return_document=ReturnDocument.AFTER, session=session)
        if rec is None: raise NotFoundError(f'Execution with uid={uid} or EDM mapping with name={data.name} not found.')
        models.WorkflowExecution_Model.model_validate(rec)
    return get_execution(uid, current_user=current_user)


class M_ModifyExecution(BaseModel):
    key: str
    #: a string for most parameters (the record validates and converts it); a dict for ModelServers
    #: (model -> server) and ModelPackages (model -> {ID, Version, Digest})
    value: str | Dict[str, str] | Dict[str, Dict[str, str]]

@api_router.patch("/executions/{uid}/set_param", tags=["Executions"])
def modify_execution_set_param(uid: str, data: M_ModifyExecution, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease)):
    perms.TODO()
    # the lease fields are written by the lease operations only (mupifDB.api.leases)
    if data.key in leases.LEASE_FIELDS:
        raise HTTPException(status_code=400, detail=f'{data.key} is set by the lease operations only.')
    if data.key == 'Status':
        if data.value == 'Scheduled':
            # taking an execution must be atomic between schedulers: PATCH executions/{uid}/claim
            raise ConflictError('Executions are taken with PATCH executions/{uid}/claim, not by setting Status=Scheduled.')
        cur = db.WorkflowExecutions.find_one({'_id': bson.objectid.ObjectId(uid)}, {'Status': 1, 'LeaseExpires': 1})
        if cur is not None and cur.get('Status') in leases.LEASED and cur.get('LeaseExpires') is not None:
            raise ConflictError(f'Execution {uid} is held by a scheduler: its status changes through POST executions/{{uid}}/transition.')
    with db_transaction() as session:
        if data.key == 'Status':
            if data.value == 'Created':
                db.WorkflowExecutions.find_one_and_update(
                    {'_id': bson.objectid.ObjectId(uid), 'Status': {'$ne': data.value}},
                    {"$set": {
                        'SubmittedDate': None,
                        'ScheduledDate': None,
                        'StartDate': None,
                        'EndDate': None,
                        'ExecutionLog': None
                    }},
                    session=session)
            if data.value == 'Pending':
                # todo check if all inputs are set
                db.WorkflowExecutions.find_one_and_update(
                    {'_id': bson.objectid.ObjectId(uid), 'Status': {'$ne': data.value}},
                    {"$set": {
                        'SubmittedDate': datetime.now().isoformat(),
                        'ScheduledDate': None,
                        'StartDate': None,
                        'EndDate': None,
                        'ExecutionLog': None
                    }},
                    session=session)
            if data.value == 'Scheduled':
                db.WorkflowExecutions.find_one_and_update(
                    {'_id': bson.objectid.ObjectId(uid), 'Status': {'$ne': data.value}},
                    {"$set": {
                        'ScheduledDate': datetime.now().isoformat(),
                        'StartDate': None,
                        'EndDate': None,
                        'ExecutionLog': None
                    }},
                    session=session)
            if data.value == 'Running':
                db.WorkflowExecutions.find_one_and_update(
                    {'_id': bson.objectid.ObjectId(uid), 'Status': {'$ne': data.value}},
                    {"$set": {
                        'StartDate': datetime.now().isoformat(),
                        'EndDate': None,
                        'ExecutionLog': None,
                        # set again by the execution script once the models are allocated; values of
                        # an earlier attempt (e.g. interrupted by a scheduler restart) must not count
                        'ModelServers': {},
                        'ModelPackages': {},
                        'workflowURI': None
                    }},
                    session=session)
            if data.value in ('Finished','Failed'):
                db.WorkflowExecutions.find_one_and_update(
                    {'_id': bson.objectid.ObjectId(uid), 'Status': {'$ne': data.value}},
                    {"$set": {
                        'EndDate': datetime.now().isoformat()
                    }},
                    session=session)
        rec = db.WorkflowExecutions.find_one_and_update({'_id': bson.objectid.ObjectId(uid)}, {"$set": {data.key: data.value}}, return_document=ReturnDocument.AFTER, session=session)
        if rec is None: raise NotFoundError(f'Execution with uid={uid} not found for update.')
        models.WorkflowExecution_Model.model_validate(rec)
    return get_execution(uid, current_user=current_user)


@api_router.patch("/executions/{uid}/schedule", tags=["Executions"])
def schedule_execution(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)):
    execution_record = perms.ensure(get_execution(uid, current_user=current_user).entity, perm='modify')
    # an execution taken by a scheduler cannot be queued again (it used to be: "== 'Created' or True"),
    # another scheduler would run it a second time
    if execution_record.Status in ('Scheduled', 'Running'):
        raise ConflictError(f'Execution {uid} is {execution_record.Status}: it cannot be scheduled again until it ends.')
    mod=M_ModifyExecution(key = "Status",value = "Pending")
    ret = modify_execution_set_param(uid, mod, current_user=current_user, _lease=None)
    # scheduled by the user: no retry delay left from earlier attempts
    db.WorkflowExecutions.update_one({'_id': bson.objectid.ObjectId(uid)}, {'$set': {'NotBefore': None, 'Deferrals': 0}})
    return ret


# --------------------------------------------------
# Leases of executions, schedulers (several schedulers at once; see mupifDB.api.leases)
# --------------------------------------------------

def ensure_scheduler_account(current_user: User_Model):
    """
    Allow the lease operations to scheduler accounts only.

    An admin account, or one listed in the environment variable ``MUPIFDB_SCHEDULER_ACCOUNTS``
    (comma-separated e-mails), e.g. the account of ``API_CREDENTIALS_FILE`` of the schedulers.
    """
    allowed = {a.strip() for a in os.environ.get('MUPIFDB_SCHEDULER_ACCOUNTS', '').split(',') if a.strip()}
    if not (current_user.rights_admin or current_user.mail in allowed):
        raise ForbiddenError('Lease operations are allowed to scheduler accounts only (admin, or MUPIFDB_SCHEDULER_ACCOUNTS).')


def _execution_or_conflict(rec, what: str) -> models.WorkflowExecution_Model:
    if rec is None:
        raise ConflictError(what)
    return models.WorkflowExecution_Model.model_validate(rec)


class M_Backoff(BaseModel):
    """Retry delay: ``min(base * 2**Deferrals, max)``, varied by ±jitter (fraction)."""
    base: float = Field(ge=0)
    max: float = Field(ge=0)
    jitter: float = Field(0., ge=0, le=1)

    def tuple(self): return (self.base, self.max, self.jitter)


class M_Claim(BaseModel):
    scheduler_id: str
    lease_seconds: float = Field(gt=0)


@api_router.patch("/executions/{uid}/claim", tags=["Leases"])
def claim_execution(uid: str, data: M_Claim, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.WorkflowExecution_Model:
    """Take a pending, due execution under a new lease (Pending -> Scheduled); 409 if another scheduler took it, or it is not pending/due."""
    ensure_scheduler_account(current_user)
    return _execution_or_conflict(leases.claim(db.WorkflowExecutions, uid, data.scheduler_id, data.lease_seconds),
                                  f'Execution {uid} cannot be claimed (taken by another scheduler, not pending, or not due).')


class M_Transition(BaseModel):
    scheduler_id: str
    epoch: int
    to: Literal['Running', 'Pending', 'Finished', 'Failed', 'Created']
    incAttempts: int = 0
    resetAttempts: bool = False
    backoff: Optional[M_Backoff] = None
    lease_seconds: Optional[float] = None


@api_router.post("/executions/{uid}/transition", tags=["Leases"])
def transition_execution(uid: str, data: M_Transition, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.WorkflowExecution_Model:
    """Change the status of an execution held under the given lease; 409 if the lease is not current or the change is not allowed."""
    ensure_scheduler_account(current_user)
    rec = leases.transition(db.WorkflowExecutions, uid, data.scheduler_id, data.epoch, data.to, incAttempts=data.incAttempts,
                            resetAttempts=data.resetAttempts, backoff=(data.backoff.tuple() if data.backoff else None),
                            leaseSeconds=data.lease_seconds)
    return _execution_or_conflict(rec, f'Execution {uid} is not held under lease {data.scheduler_id}:{data.epoch}, or cannot change to {data.to}.')


class M_Defer(BaseModel):
    backoff: M_Backoff


@api_router.patch("/executions/{uid}/defer", tags=["Leases"])
def defer_execution(uid: str, data: M_Defer, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.WorkflowExecution_Model:
    """Postpone a pending execution whose resources are unavailable (attempt + 1, retry delay); 409 if another scheduler did it already."""
    ensure_scheduler_account(current_user)
    return _execution_or_conflict(leases.defer(db.WorkflowExecutions, uid, data.backoff.tuple()),
                                  f'Execution {uid} was deferred or claimed by another scheduler, or is not pending.')


class M_Takeover(BaseModel):
    scheduler_id: str
    lease_seconds: float = Field(gt=0)
    limit: int = Field(50, ge=1)


@api_router.post("/executions/leases/takeover", tags=["Leases"])
def takeover_executions(data: M_Takeover, current_user: User_Model = Depends(get_current_authenticated_user)) -> List[models.WorkflowExecution_Model]:
    """Take over executions whose lease expired and whose scheduler is not alive; the caller cleans them up and requeues them."""
    ensure_scheduler_account(current_user)
    return [models.WorkflowExecution_Model.model_validate(r) for r in leases.takeOver(db.WorkflowExecutions, db.Schedulers, data.scheduler_id, data.lease_seconds, data.limit)]


class M_TakeoverOwn(BaseModel):
    scheduler_id: str
    instance: str
    lease_seconds: float = Field(gt=0)


@api_router.post("/executions/leases/takeover-own", tags=["Leases"])
def takeover_own_executions(data: M_TakeoverOwn, current_user: User_Model = Depends(get_current_authenticated_user)) -> List[models.WorkflowExecution_Model]:
    """At the start of a scheduler: take over the executions of its previous process (same ID); 409 if the identity is not held."""
    ensure_scheduler_account(current_user)
    return [models.WorkflowExecution_Model.model_validate(r) for r in leases.takeOverOwn(db.WorkflowExecutions, db.Schedulers, data.scheduler_id, data.instance, data.lease_seconds)]


class M_Acquire(BaseModel):
    instance: str
    host: str = ''
    pid: int = 0
    heartbeat_seconds: float = Field(gt=0)
    #: take the identity also from this instance (found dead by the caller: same host, process gone)
    replace: Optional[str] = None


@api_router.post("/schedulers/{sid}/acquire", tags=["Leases"])
def acquire_scheduler_identity(sid: str, data: M_Acquire, current_user: User_Model = Depends(get_current_authenticated_user)) -> bool:
    """Take the scheduler identity *sid* for a process; 409 if another live process holds it."""
    ensure_scheduler_account(current_user)
    if not leases.acquireIdentity(db.Schedulers, sid, data.instance, data.host, data.pid, data.heartbeat_seconds, replace=data.replace):
        raise ConflictError(f'Scheduler identity {sid} is held by another running scheduler process.')
    return True


class M_LeaseRef(BaseModel):
    weid: str
    epoch: int


class M_Heartbeat(BaseModel):
    instance: str
    heartbeat_seconds: float = Field(gt=0)
    lease_seconds: float = Field(gt=0)
    leases: List[M_LeaseRef] = []
    stats: Optional[Dict[str, Any]] = None
    draining: Optional[bool] = None


class M_HeartbeatResponse(BaseModel):
    #: whether the process still holds the scheduler identity (False: it must stop)
    identity: bool
    #: executions still held under the given leases (renewed); the others were lost
    held: List[str]


@api_router.post("/schedulers/{sid}/heartbeat", tags=["Leases"])
def scheduler_heartbeat(sid: str, data: M_Heartbeat, current_user: User_Model = Depends(get_current_authenticated_user)) -> M_HeartbeatResponse:
    """Renew the heartbeat of a scheduler and the leases of its executions, in one call."""
    ensure_scheduler_account(current_user)
    if not leases.heartbeat(db.Schedulers, sid, data.instance, data.heartbeat_seconds, stats=data.stats, draining=data.draining):
        return M_HeartbeatResponse(identity=False, held=[])
    held = leases.renew(db.WorkflowExecutions, sid, [(l.weid, l.epoch) for l in data.leases], data.lease_seconds)
    return M_HeartbeatResponse(identity=True, held=sorted(held))


class M_Release(BaseModel):
    instance: str


@api_router.post("/schedulers/{sid}/release", tags=["Leases"])
def release_scheduler_identity(sid: str, data: M_Release, current_user: User_Model = Depends(get_current_authenticated_user)) -> bool:
    """Give up a scheduler identity at a clean shutdown."""
    ensure_scheduler_account(current_user)
    leases.releaseIdentity(db.Schedulers, sid, data.instance)
    return True


@api_router.get("/schedulers", tags=["Leases"])
def get_schedulers(current_user: User_Model = Depends(get_current_authenticated_user)) -> List[models.SchedulerInstance_Model]:
    """List the registered schedulers (live and not), with their heartbeat and statistics."""
    live = leases.liveSchedulers(db.Schedulers)
    return [models.SchedulerInstance_Model.model_validate(r | {'Live': r['_id'] in live}) for r in db.Schedulers.find()]


# --------------------------------------------------
# IOData
# --------------------------------------------------

@api_router.get("/iodata/{uid}", tags=["IOData"])
def get_execution_iodata(uid: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> models.IODataRecord_Model:
    res = db.IOData.find_one({'_id': bson.objectid.ObjectId(uid)})
    if res is None:
        raise NotFoundError(f'Database reports no IOData with uid={uid}.')
    return perms.ensure(models.IODataRecord_Model.model_validate(res))

# TODO: pass and store parent data as well
@api_router.post("/iodata", tags=["IOData"])
def insert_execution_iodata(data: models.IODataRecord_Model, current_user: User_Model = Depends(get_current_authenticated_user)):
    perms.ensure(data,perm='child',on='parent')
    res = db.IOData.insert_one(data.model_dump_db())
    return str(res.inserted_id)


# @api_router.patch("/iodata/", tags=["IOData"])
# def set_execution_iodata(data: M_Dict):
#     res = db.IOData.insert_one(data.entity)
#     return str(res.inserted_id)


# --------------------------------------------------
# Files
# --------------------------------------------------

async def get_temp_dir():
    tdir = tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB')
    try:
        yield tdir.name
    finally:
        del tdir

CHUNK_SIZE = 1024 * 1024  # 1 MB chunks

@api_router.get("/file/{uid}", tags=["Files"])
def get_file(
    uid: str,
    current_user: User_Model = Depends(get_current_authenticated_user),
):
    try:
        oid = bson.objectid.ObjectId(uid)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid UID format.")

    fs = gridfs.GridFS(db)
    try:
        foundfile = fs.get(oid)
    except gridfs.errors.NoFile:
        raise HTTPException(status_code=404, detail=f"Database reports no file with {uid=}.")

    perms.ensure(models.GridFSFile_Model.model_validate(foundfile._file))

    def iterfile():
        while chunk := foundfile.read(CHUNK_SIZE):
            yield chunk

    clean_filename = os.path.basename(foundfile.filename or f"file_{uid}").replace('"', '')
    encoded_filename = urllib.parse.quote(clean_filename)

    headers = {
        "Content-Disposition": f'attachment; filename="{clean_filename}"; filename*=utf-8\'\'{encoded_filename}',
        "Content-Length": str(foundfile.length),
    }

    return StreamingResponse(
        iterfile(),
        media_type=getattr(foundfile, "content_type", "application/octet-stream") or "application/octet-stream",
        headers=headers,
    )

# @api_router.get("/file/{uid}", tags=["Files"])
# def get_file(uid: str, tdir=Depends(get_temp_dir), current_user: User_Model = Depends(get_current_authenticated_user)):
#     fs = gridfs.GridFS(db)
#     foundfile = fs.get(bson.objectid.ObjectId(uid))
#     if not foundfile: raise NotFoundError('Database reports no file with {uid=}.')
#     # open the corresponding record in fs.files to check perms
#     perms.ensure(models.GridFSFile_Model.model_validate(db.get_collection('fs.files').find_one({'_id': bson.objectid.ObjectId(uid)})))
#     wfile = io.BytesIO(foundfile.read())
#     fn = foundfile.filename
#     return StreamingResponse(wfile, headers={"Content-Disposition": "attachment; filename=" + fn})

# TODO: needs parent as parameter, so that perms can be checked
@api_router.post("/file", tags=["Files"])
def upload_file(file: UploadFile, current_user: User_Model = Depends(get_current_authenticated_user)):
    perms.TODO()
    if file:
        fs = gridfs.GridFS(db)
        sourceID = fs.put(file.file, filename=file.filename)
        return str(sourceID)
    return None


@api_router.get("/property_array_data/{fid}/{i_start}/{i_count}", tags=["Additional"])
def get_property_array_data(fid: str, i_start: int, i_count: int, current_user: User_Model = Depends(get_current_authenticated_user)):
    # XXX: make a direct function call, no need to go through REST API again (or is that for granta?)
    pfile, fn = mupifDB.restApiControl.getBinaryFileByID(fid) # checks perms
    with tempfile.TemporaryDirectory(dir="/tmp", prefix='mupifDB') as tempDir:
        full_path = tempDir + "/file.h5"
        f = open(full_path, 'wb')
        f.write(pfile)
        f.close()
        prop = mp.ConstantProperty.loadHdf5(full_path)
        propval = prop.getValue()
        tot_elems = propval.shape[0]
        id_start = int(i_start)
        id_num = int(i_count)
        if id_num <= 0:
            id_num = tot_elems
        id_end = id_start + id_num
        sub_propval = propval[id_start:id_end]
        return sub_propval.tolist()


@api_router.get("/field_as_vtu/{fid}", tags=["Additional"])
def get_field_as_vtu(fid: str, tdir=Depends(get_temp_dir), current_user: User_Model = Depends(get_current_authenticated_user)):
    # XXX: make a direct function call, no need to go through REST API again (or is that for granta?)
    pfile, fn = mupifDB.restApiControl.getBinaryFileByID(fid)
    full_path = tdir + "/file.h5"
    f = open(full_path, 'wb')
    f.write(pfile)
    f.close()
    field = mp.Field.makeFromHdf5(fileName=full_path)[0]
    full_path_vtu = tdir+'/file.vtu'
    field.toMeshioMesh().write(full_path_vtu)
    return FileResponse(path=full_path_vtu, headers={"Content-Disposition": "attachment; filename=file.vtu"})


# --------------------------------------------------
# Stats
# --------------------------------------------------

@api_router.post("/logs", tags=["Logs"])
def insert_log(data: dict, request: Request, current_user: User_Model = Depends(get_current_authenticated_user)):
    # perms.notRemote(request,'inserting logging data')
    res = db.Logs.insert_one(data)
    return str(res.inserted_id)


# --------------------------------------------------
# Stats
# --------------------------------------------------

def schedulers_statistics() -> tuple[bool, dict]:
    """
    Statistics of the schedulers of the deployment: ``(any scheduler alive, counters)``.

    Schedulers send their counters with their heartbeat (registry ``Schedulers``, see
    mupifDB.api.leases); the counters of the live ones are added up: running, scheduled and
    processed executions, and the load over their summed capacity. The database queue (pending)
    is the same for all, so its maximum is taken; waiting = pending + scheduled. Without any
    registered scheduler (older schedulers), the single statistics document ``Stat`` and the
    pidfile of a scheduler on this host are used, as before.
    """
    live = leases.liveSchedulers(db.Schedulers)
    stats = [r.get('Stats') or {} for r in db.Schedulers.find({'_id': {'$in': sorted(live)}})] if live else []
    if not stats:
        if db.Schedulers.estimated_document_count() == 0:
            rec = db.Stat.find_one() or {}
            alive = False
            try:
                with open('mupifDB_scheduler_pidfile') as f:
                    alive = psutil.pid_exists(int(f.read()))
            except (OSError, ValueError):
                pass
            return alive, dict(rec.get('scheduler', {}))
        return False, {}
    total = lambda k: sum(int(s.get(k) or 0) for s in stats)
    running, scheduled = total('runningTasks'), total('scheduledTasks')
    pending = max(int(s.get('pendingTasks') or 0) for s in stats)
    capacity = total('capacity')
    return True, dict(runningTasks=running, scheduledTasks=scheduled, processedTasks=total('processedTasks'), pendingTasks=pending,
                      waitingTasks=pending + scheduled, load=(round(100 * running / capacity) if capacity else max(float(s.get('load') or 0) for s in stats)))


@api_router.get("/status", tags=["Stats"])
def get_status(current_user: User_Model = Depends(get_current_authenticated_user)):
    mupifDBStatus = 'OK'
    # several schedulers may run, on other hosts: alive if any has a live heartbeat
    alive, stat = schedulers_statistics()
    return models.MupifDBStatus_Model(
        schedulerStatus='OK' if alive else 'Failed',
        mupifDBStatus=mupifDBStatus,
        # roundtrip to execution_statistics below via API request back to us? wth
        totalStat=mupifDB.schedulerstat.getGlobalStat(),
        schedulerStat=models.MupifDBStatus_Model.Stat_Model.SchedulerStat_Model.model_validate({k: v for k, v in stat.items() if k in SCHEDULER_STAT_KEYS})
    )


@api_router.get("/execution_statistics", tags=["Stats"])
def get_execution_statistics(current_user: User_Model = Depends(get_current_authenticated_user)) -> models.MupifDBStatus_Model.ExecutionStatistics_Model:
    return executionStatusCounts(client.MuPIF)


@api_router.get("/settings", tags=["Settings"])
def get_settings(current_user: User_Model = Depends(get_current_authenticated_user)):
    table = db.Settings
    for s in table.find():
        del s['_id']
        return s
    return {}


@api_router.get("/database/maybe_init", tags=["Settings"])
def db_init(request: Request, current_user: User_Model = Depends(get_current_authenticated_user)):
    if 'Settings' not in db.list_collection_names():
        for coll, rec in [
            ('Settings', {'projectName': 'TEST', 'projectLogoUrl': 'https://raw.githubusercontent.com/mupif/mupifDB/bd297a4a719336cd9672cfe73f31f7cbe2b4e029/webapi/static/images/mupif-logo.png'}),
            ('UseCases', models.UseCase_Model(_id=None, ucid='Demo', Description='Demo usecase').model_dump()),
            ('Stat', models.MupifDBStatus_Model.Stat_Model(_id=None).model_dump(mode="json")),
            ('Workflows', None),
            ('WorkflowsHistory', None),
            ('WorkflowExecutions', None),
            ('IOData', None)
        ]:
            try:
                c = db.create_collection(coll)
                if rec is None:
                    continue
                try:
                    c.insert_one(rec)
                except Exception:
                    log.exception(f'Error populating initial collection {coll} with {rec}.')
            except Exception as e:
                log.exception(f'Error creating initial collection {coll}.')

    try:
        # Ensure Demo usecase exists before calling postWorkflowFiles
        if 'UseCases' not in db.list_collection_names():
            db.create_collection('UseCases')
        if db['UseCases'].find_one({'ucid': 'Demo'}) is None:
            demo_usecase = models.UseCase_Model(_id=None, ucid='Demo', Description='Demo usecase').model_dump()
            db['UseCases'].insert_one(demo_usecase)

        auth_header = request.headers.get("Authorization") or request.cookies.get("access_token")
        from mupifDB import restApiControl

        with restApiControl.useAuthToken(auth_header):
            found = restApiControl.getWorkflowRecordsWithUsecase('Demo')
            existing = {rec.wid for rec in found}
            if 'Workflow01' not in existing:
                restApiControl.postWorkflowFiles('Demo', os.path.dirname(os.path.abspath(__file__))+'/demo/workflowdemo01.py', [])
            if 'Workflow02' not in existing:
                restApiControl.postWorkflowFiles('Demo', os.path.dirname(os.path.abspath(__file__))+'/demo/workflowdemo02.py', [])
            if 'Workflow03' not in existing:
                restApiControl.postWorkflowFiles('Demo', os.path.dirname(os.path.abspath(__file__))+'/demo/workflowdemo03.py', [])

    except Exception as e:
        log.exception(f'Error: {e}.')
    return True




#: fields of the scheduler statistics stored in the database (document of db.Stat, key "scheduler");
#: the scheduler copies them there (PATCH below), GET returns them
SCHEDULER_STAT_KEYS = ["runningTasks", "scheduledTasks", "load", "processedTasks", "waitingTasks", "pendingTasks"]


@api_router.get("/scheduler_statistics", tags=["Stats"])
@api_router.get("/scheduler_statistics/", tags=["Stats"], include_in_schema=False)
def get_scheduler_statistics(current_user: User_Model = Depends(get_current_authenticated_user)):
    """Counters of the schedulers, summed over the live ones (see :func:`schedulers_statistics`)."""
    _, stat = schedulers_statistics()
    return {k: stat[k] for k in SCHEDULER_STAT_KEYS if k in stat}


class M_ModifyStatistics(BaseModel):
    """
    Change of the scheduler statistics in the database.

    Either one field (*key*, *value*; the original form) or several at once (*values*). The
    scheduler sends all fields at once, so that the stored statistics are always consistent (with
    one request per field, a failure in between left some fields stale) and the copy costs one
    request instead of four.
    """
    #: field name with the "scheduler." prefix, e.g. "scheduler.runningTasks"
    key: Optional[str] = None
    value: Optional[int] = None
    #: several fields at once: field name with the "scheduler." prefix -> value
    values: Optional[Dict[str, int]] = None


@api_router.patch("/scheduler_statistics", tags=["Stats"])
@api_router.patch("/scheduler_statistics/", tags=["Stats"], include_in_schema=False)
def set_scheduler_statistics(data: M_ModifyStatistics, request: Request, current_user: User_Model = Depends(get_current_authenticated_user)):
    # perms.notRemote(request,'modifying scheduler statistics')
    allowed = {"scheduler." + k for k in SCHEDULER_STAT_KEYS}
    changes = dict(data.values or {})
    if data.key is not None and data.value is not None:
        changes[data.key] = data.value
    # unknown fields are ignored, as before; nothing is stored unless all of them are known
    if not changes or not set(changes) <= allowed:
        return False
    db.Stat.update_one({}, {"$set": {k: int(v) for k, v in changes.items()}})
    return True


@api_router.get("/execution-status2", tags=["Stats"])
@api_router.get("/execution-status2/", tags=["Stats"], include_in_schema=False)
def get_execution_status2(current_user: User_Model = Depends(get_current_authenticated_user)) -> models.MupifDBStatus_Model.ExecutionStatistics_Model:
    """Numbers of executions by status (same as the monitoring API, see :mod:`mupifDB.api.execstats`)."""
    return executionStatusCounts(client.MuPIF)


@api_router.get("/status2", tags=["Stats"])
@api_router.get("/status2/", tags=["Stats"], include_in_schema=False)
def get_status2(current_user: User_Model = Depends(get_current_authenticated_user)):
    ns = None
    try:
        ns = mp.pyroutil.connectNameserver()
        nameserverStatus = 'OK'
    except:
        nameserverStatus = 'Failed'
    # get Scheduler status
    schedulerStatus = 'Unknown'
    if ns is not None:
        schedulerStatus = 'Failed'
        query = ns.yplookup(meta_any={"type:scheduler"}) # type: ignore
        try:
            for name, (uri, metadata) in query.items():
                s = Pyro5.api.Proxy(uri)
                st = s.getStatistics()
                schedulerStatus = 'OK'
        except Exception as e:
            print(str(e))

    # get DMS status
    if (client):
        DMSStatus = 'OK'
    else:
        DMSStatus = 'Failed'

    return {'nameserver': nameserverStatus, 'dms': DMSStatus, 'scheduler': schedulerStatus, 'name': os.environ["MUPIF_VPN_NAME"]}


@api_router.get("/scheduler-status2", tags=["Stats"])
@api_router.get("/scheduler-status2/", tags=["Stats"], include_in_schema=False)
def get_scheduler_status2(current_user: User_Model = Depends(get_current_authenticated_user)):
    ns = mp.pyroutil.connectNameserver()
    return mp.monitor.schedulerInfo(ns)


@api_router.get("/ns-status2", tags=["Stats"])
@api_router.get("/ns-status2/", tags=["Stats"], include_in_schema=False)
def get_ns_status2(current_user: User_Model = Depends(get_current_authenticated_user)):
    ns = mp.pyroutil.connectNameserver()
    return mp.monitor.nsInfo(ns)


@api_router.get("/vpn-status2", tags=["Stats"])
@api_router.get("/vpn-status2/", tags=["Stats"], include_in_schema=False)
def get_vpn_status2(current_user: User_Model = Depends(get_current_authenticated_user)):
    return mp.monitor.vpnInfo(hidePriv=False)


@api_router.get("/jobmans-status2", tags=["Stats"])
@api_router.get("/jobmans-status2/", tags=["Stats"], include_in_schema=False)
def get_jobmans_status2(current_user: User_Model = Depends(get_current_authenticated_user)):
    ns = mp.pyroutil.connectNameserver()
    return mp.monitor.jobmanInfo(ns)


# --------------------------------------------------
# UI
# --------------------------------------------------

@base_router.get("/login_fallback", response_class=HTMLResponse, tags=["User Interface"], include_in_schema=False)
def ui_login():
    # f = open('../UI/login.html', 'r')
    f = open('../../../mupifWeb/login_fallback.html', 'r')
    content = f.read()
    f.close()
    return HTMLResponse(content=content, status_code=200)


@base_router.get("/api/UI", response_class=HTMLResponse, tags=["User Interface"], include_in_schema=False)
def ui_redirect():
    return RedirectResponse(url="/UI")


@base_router.get("/UI", response_class=HTMLResponse, tags=["User Interface"], include_in_schema=False)
def ui():
    # f = open('../UI/index.html', 'r')
    f = open(f'{MUPIF_WEB_UI_PATH}/index.html', 'r')
    content = f.read()
    f.close()
    return HTMLResponse(content=content, status_code=200)


MIME_TYPES = {
    ".js": "text/javascript",
    ".css": "text/css",
    ".html": "text/html",
    ".json": "application/json",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".woff": "font/woff",
    ".woff2": "font/woff2",
}

ALLOWED_FILES = [
    'ui.bundle.js',
    'login_fallback.bundle.js'
]

@base_router.get("/UI/{file_path:path}", tags=["User Interface"], include_in_schema=False)
def get_ui_file(file_path: str):
    if '..' in file_path or file_path.startswith('/'):
        return Response(status_code=403)

    full_path = os.path.join(MUPIF_WEB_UI_PATH, file_path)
    file_name = os.path.basename(file_path)
    if file_name not in ALLOWED_FILES:
        return ui()
    
    if not os.path.exists(full_path) or not os.path.isfile(full_path):
        print(f"{file_path} not found")
        return Response(status_code=404)

    file_ext = os.path.splitext(file_path)[1].lower()
    media_type = MIME_TYPES.get(file_ext, "application/octet-stream")
    
    try:
        with open(full_path, 'r', encoding='utf-8') as f:
            content = f.read()

        return PlainTextResponse(content=content, media_type=media_type, status_code=200)

    except Exception as e:
        print(f"Error reading file {file_path}: {e}")
        return Response(status_code=500)


# --------------------------------------------------
# Home page
# --------------------------------------------------

thisDir = os.path.dirname(os.path.abspath(__file__))
home_dir_path = os.path.abspath(os.path.join(thisDir, "..", "..", "base_www"))
home_index_file_path = os.path.abspath(os.path.join(home_dir_path, "index.html"))

@home_router.get("/webfonts/{font_name}", include_in_schema=False)
async def get_home_font(font_name: str):
    font_path = Path(home_dir_path) / "webfonts" / font_name
    return FileResponse(font_path)

@home_router.get("/", response_class=HTMLResponse, tags=["Home User Interface"], include_in_schema=False)
def home():
    f = open(home_index_file_path, 'r')
    content = f.read()
    f.close()
    return HTMLResponse(content=content, status_code=200)

@home_router.get("/{file_path:path}", tags=["Home User Interface"], include_in_schema=False)
def get_home_file(file_path: str):
    if '..' in file_path or file_path.startswith('/'):
        return Response(status_code=403)

    full_path = os.path.join(home_dir_path, file_path)
    file_name = os.path.basename(file_path)


    if not os.path.exists(full_path) or not os.path.isfile(full_path):
        print(f"{file_path} not found")
        return Response(status_code=404)

    file_ext = os.path.splitext(file_path)[1].lower()
    media_type = MIME_TYPES.get(file_ext, "application/octet-stream")
    
    try:
        with open(full_path, 'r', encoding='utf-8') as f:
            content = f.read()
        return PlainTextResponse(content=content, media_type=media_type, status_code=200)

    except Exception as e:
        print(f"Error reading file {file_path}: {e}")
        return Response(status_code=500)


# --------------------------------------------------
# Monitor
# --------------------------------------------------

@monitor_router.get("/", response_class=HTMLResponse, tags=["Monitor User Interface"], include_in_schema=False)
async def monitor(request: Request, current_user: Optional[User_Model] = Depends(get_optional_user)):
    if current_user is None:
        return RedirectResponse(url=f"/login_fallback?redirectTo={request.url.path}")
    
    return FileResponse(MONITOR_INDEX_PATH)

@monitor_router.get("/{file_path:path}", tags=["Monitor User Interface"], include_in_schema=False)
async def get_monitor_file(file_path: str):
    full_path = Path(MONITOR_SPA_PATH).resolve() / file_path

    if not str(full_path).startswith(str(Path(MONITOR_SPA_PATH).resolve())):
        return Response(status_code=403)

    if not full_path.is_file():
        print(f"{file_path} not found")
        return Response(status_code=404)

    return FileResponse(full_path)

# --------------------------------------------------
# ---
# --------------------------------------------------

def _edm_error_detail(e: BaseException) -> str:
    'Message of exception *e* for an HTTP error response (KeyError quotes its message otherwise).'
    if isinstance(e,KeyError) and len(e.args)==1 and isinstance(e.args[0],str): return e.args[0]
    return f'{e.__class__.__name__}: {e}'

def _edm_http_errors(func):
    '''
    Report the errors of an EDM endpoint as HTTP errors with the reason, instead of 500.

    404: unknown database (no schema), entity type, entity or file (``KeyError``,
    ``gridfs.errors.NoFile``); 400: invalid path, value, schema or filter (``ValueError``,
    ``IndexError``, ``AttributeError``, ``TypeError``, ``RuntimeError``, ``AssertionError``,
    invalid IDs, incompatible units). HTTP errors raised by the endpoint pass unchanged.

    :param func: the endpoint function (synchronous)
    :return: the wrapped function, with the signature of *func* (as FastAPI reads it)
    '''
    import functools
    @functools.wraps(func)
    def wrapper(*args,**kw):
        try:
            return func(*args,**kw)
        except HTTPException:
            raise
        except (KeyError,gridfs.errors.NoFile) as e:
            raise HTTPException(status_code=404,detail=_edm_error_detail(e)) from e
        except (ValueError,IndexError,AttributeError,TypeError,RuntimeError,AssertionError,InvalidId,au.UnitsError) as e:
            raise HTTPException(status_code=400,detail=_edm_error_detail(e)) from e
    return wrapper


#: MongoDB databases which are never EDM databases: the database of MuPIF DB itself and the system ones
_EDM_RESERVED_DBS={db.name,'admin','local','config'}

#: entity type names colliding with the collections or URLs of an EDM database (schema, files)
_EDM_RESERVED_TYPES={'schema','blob'}

#: query operators which run JavaScript on the database server, refused in EDM queries
_EDM_FORBIDDEN_QUERY_OPERATORS={'$where','$function','$accumulator'}

def _edm_check_db(edmDb: str, type: Optional[str]=None) -> None:
    '''
    Check that *edmDb* is an EDM database (it has a schema and is not reserved) and that *type*, if
    given, is one of its entity types. Endpoints accessing collections or files of the database
    directly (not through the schema) call this first.

    :param str edmDb: name of the database
    :param str type: entity type, or ``None``
    :raises KeyError: if the database is reserved or has no schema, or the type is not in the schema
    '''
    if edmDb in _EDM_RESERVED_DBS: raise KeyError(f'{edmDb} is not an EDM database.')
    sch=GG.schema_get(edmDb) # KeyError if the database has no schema
    if type is not None and type not in sch.root: raise KeyError(f'No entity type {type} in the schema of the EDM database {edmDb}.')

def _edm_check_query(query: Any) -> None:
    '''
    Refuse operators running JavaScript on the database server in a MongoDB *query* (recursively).

    :param query: the query (dictionaries and lists are searched)
    :raises ValueError: if the query uses one of *_EDM_FORBIDDEN_QUERY_OPERATORS*
    '''
    if isinstance(query,dict):
        for k,v in query.items():
            if k in _EDM_FORBIDDEN_QUERY_OPERATORS: raise ValueError(f'The query operator {k} is not allowed.')
            _edm_check_query(v)
    elif isinstance(query,list):
        for v in query: _edm_check_query(v)


class M_FindParams(BaseModel):
    filter: dict


@api_router.put("/EDM/{db}/{type}/find", tags=["EDM"])
@_edm_http_errors
def edm_find(db: str, type: str, data: M_FindParams, current_user: User_Model = Depends(get_current_authenticated_user)):
    """
    IDs of the entities of type *type* in the EDM database *db* which match a MongoDB query.

    The body is ``{"filter": {...}}``, a MongoDB query applied to the entities as they are stored: a
    value attribute is a sub-document, e.g. ``{"name.value": "mat0"}`` or
    ``{"length.value": {"$gt": 2}}`` (numbers in the unit of the schema); metadata are under ``meta``,
    e.g. ``{"meta.execution": "<execution ID>"}``. An empty filter matches all entities. Very large
    entities (stored in GridFS) are never matched by their attributes. Operators running JavaScript
    on the server (``$where``, ``$function``, ``$accumulator``) are refused.
    """
    _edm_check_db(db,type)
    _edm_check_query(data.filter)
    res = GG.db_get(db)[type].find(data.filter)
    ids = [str(r["_id"]) for r in res]
    return ids


# --------------------------------------------------
# EDM Visualizer
# --------------------------------------------------

@edm_visualizer_router.get("/", response_class=HTMLResponse, tags=["EDM Visualizer User Interface"], include_in_schema=False)
def edm_visualizer():
    f = open(EDM_VISUALIZER_INDEX_PATH, 'r')
    content = f.read()
    f.close()
    return HTMLResponse(content=content, status_code=200)


# --------------------------------------------------
# EDM
# --------------------------------------------------

class ItemSchema(pydantic.BaseModel):
    'One data item in database schema'
    dtype: Literal['f','i','?','str','bytes','object']='f'
    unit: Optional[str]=None
    shape: Annotated[List[int], Field(min_length=0,max_length=5)]=[]
    link: Optional[str]=None
    implicit: Dict[str,Union[str,int]]=pydantic.Field(default_factory=dict)

    def is_a_quantity(self):
        return self.dtype in ('f','i','?')

    @pydantic.field_validator("unit")
    def unit_valid(cls,v):
        if v is None: return
        try: au.Unit(v)
        except BaseException as e:
            print('Error validating unit {v} but exception not propagated??')
            raise
        return v

    @pydantic.model_validator(mode='after')
    def dtype_shape(self) -> Self:
        if self.dtype=='bytes' and self.shape!=[]: raise ValueError('bytes must have no shape specified')
        if self.dtype=='objects' and self.shape!=[]: raise ValueError('objects must have no shape specified')
        return self

    @pydantic.model_validator(mode='after')
    def link_shape(self) -> Self:
        if self.link is not None:
            if len(self.shape)>1: raise ValueError('links must be either scalar (shape=[]) or 1d array (shape=[num]).')
            if self.unit is not None: raise ValueError('unit not permitted with links')
            if self.implicit and len(self.implicit)>0: raise ValueError('implicit values not permitted with links')
        return self


class SchemaSchema(pydantic.RootModel):
    'Schema of the schema itself; read via model_validate'
    root: typing.Dict[str,typing.Dict[str,ItemSchema]]

    @pydantic.model_validator(mode='after')
    def _links_valid(self):
        for T,fields in self.root.items():
            # must handle repeated validation
            if 'meta' in fields:
                if fields['meta']!=ItemSchema(dtype='object'): raise ValueError(f'{T}: "meta" field may not be specified in schema (is added automatically).')
            else:
                assert 'meta' not in fields
                fields['meta']=ItemSchema(dtype='object')
            for f,i in fields.items():
                if i.link is None: continue
                if i.link not in self.root.keys(): raise ValueError(f'{T}.{f}: link to undefined collection {i.link}.')
        return self

class StrModel(pydantic.BaseModel):
    value: Union[str,List[str],List[List[str]],List[List[List[str]]],List[List[List[List[str]]]]]
    def schema_check(self,prefix,item):
        assert item.dtype=='str'
        arr=np.array(self.value,dtype='str') # this check that list dimensions are consistent
        if len(arr.shape)!=len(item.shape): raise ValueError(f'{prefix}: inconsistent dimensionality (schema: {item.shape}, data: {arr.shape})')
        for d in range(arr.ndim):
            if item.shape[d]>0 and arr.shape[d]!=item.shape[d]: raise ValueError(f'{prefix}: dimension {d} invalid (schema: {item.shape[d]}, data: {arr.shape[d]}; overall shape: {item.shape})')
        return arr.tolist()

class BytesModel(pydantic.BaseModel):
    value: str
    encoding: str

##
## VARIOUS HELPER FUNCTIONS
##

# characters used in bson IDs
_setLowercaseNum=set(string.ascii_lowercase+string.digits)

def _is_object_id(o):
    '''Desides whether *o* is string representation of bson.objectid.ObjectId'''
    return isinstance(o,str) and len(o)==24 and set(o)<=_setLowercaseNum
    len(o)==24

def _apply_link(item,o,func):
    '''Applies *func* to scalar link or list link, and returns the result (as scalar or list, depending on the schema)'''
    assert item.link is not None
    assert len(item.shape) in (0,1)
    if len(item.shape)==1: return [func(obj=o_,index=ix) for ix,o_ in enumerate(o)]
    return func(obj=o,index=None)

from collections.abc import Iterable
def _flatten(items, ignore_types=(str, bytes)):
    '''Flattens possibly nested sequence'''
    for x in items:
        if isinstance(x, Iterable) and not isinstance(x, ignore_types): yield from _flatten(x, ignore_types)
        else: yield x

import numpy as np
import sys
# backwards-compatible Sequence generic
# https://stackoverflow.com/a/71610402
if sys.version_info<(3,9): from typing import Sequence
else: from collections.abc import Sequence
Seq=Sequence

from pydantic import StrictInt, StrictFloat

# validation with plain int (coming before float, as before) will corrode float to int
# see https://pydantic-docs.helpmanual.io/usage/models/#data-conversion
# use StrictFloat and StrictInt instead

# THIS takes a long long time on big data, disabling it
# @pydantic.validate_arguments()
#
def _validated_quantity_2(
        itemName: str,
        item: ItemSchema,
        value: Union[
            StrictFloat, StrictInt,
            Seq[StrictFloat], Seq[StrictInt],
            Seq[Seq[StrictFloat]], Seq[Seq[StrictInt]],
            Seq[Seq[Seq[StrictFloat]]], Seq[Seq[Seq[StrictInt]]],
            Seq[Seq[Seq[Seq[StrictFloat]]]], Seq[Seq[Seq[Seq[StrictInt]]]]
        ],
        unit: Optional[str]=None
    ):
    '''
    Converts value and optional unit to either np.array or astropy.units.Quantity — depending on whether the schema has unit or not. Checks 
    
    * dtype compatibility (won't accept floats/complex into an integer array)
    * dimension compatibility (will reject 2d array where schema specifies scalar or 1d array, and similar)
    * shape compatibility (will reject 4-vector where schema specified 3-vector; schema may use -1 in dimension where no check will be done; i.e. 3×? array has shape [3,-1])
    * unit compatibility: whether *unit* and schema unit are compatible; and will convert value to the schema unit before returning
    
    Returns np.array (no unit in the schema) or astropy.unit.Quantity (in schema units).
    '''
    assert item.link is None
    # 1. create np.array
    # 1a. check numeric type convertibility (must be done item-by-item; perhaps can be optimized later?)
    if 0:
        if isinstance(value,Sequence):
            for it in _flatten(value):
                if not np.can_cast(it, item.dtype, casting='same_kind'): raise ValueError(f'{itemName}: type mismatch: item {it} cannot be cast to dtype {item.dtype} (using same_kind)')
    np_val = np.array(value, dtype=item.dtype)
    # 1b. check shape
    if len(item.shape) is not None:
        if len(item.shape) != np_val.ndim: raise ValueError(f'{itemName}: dimension mismatch: {np_val.ndim} (shape {np_val.shape}), should be {len(item.shape)} (shape {item.shape})')
        for d in range(np_val.ndim):
            if item.shape[d] > 0 and np_val.shape[d] != item.shape[d]: raise ValueError(f'{itemName}: shape mismatch: axis {d}: {np_val.shape[d]} (should be {item.shape[d]})')
    # 2. handle units
    # 2a. schema has unit, data does not; or vice versa
    if (unit is None) != (item.unit is None): raise ValueError(f'{itemName}: unit mismatch: unit is "{unit}" but schema unit is "{item.unit}".')
    
    # 2b. no unit, return np_val only
    if item.unit is None: return np_val
    # 2c. has unit, convert to schema unit (will raise exception if units are not compatible) and return au.Quantity
    return (np_val*au.Unit(unit)).to(item.unit)

def _validated_quantity(itemName: str, item: ItemSchema, data):
    '''
    Gets sequence (value only) or dict as {'value':..} or {'value':..,'unit':..};
    passes that to _validated_quantity_2, which will do the proper data check and conversions;
    returns validated quantity as either np.array or astropy.units.Quantity

    :param str itemName: name of the attribute, for error messages
    :param ItemSchema item: schema of the attribute
    :param data: the value: a number or a (nested) list of numbers without unit, or a dictionary
        ``{"value": ...}`` or ``{"value": ..., "unit": ...}``
    :raises ValueError: if *data* does not fit the schema (or a dictionary has no ``value``)
    '''
    # a bare (nested) list of numbers; strings are sequences too, but not numbers
    if isinstance(data,Sequence) and not isinstance(data,str): return _validated_quantity_2(itemName,item,value=data,unit=None)
    elif isinstance(data,dict):
        # if extras:=(data.keys()-{'value','unit'}):
        #     raise ValueError(f'Quantity has extra keywords: {", ".join(extras)} (only value, unit allowed).')
        if 'value' not in data: raise ValueError(f'{itemName}: a quantity must be given as {{"value": ...}} or {{"value": ..., "unit": ...}} (keys given: {", ".join(data.keys())}).')
        return _validated_quantity_2(itemName, item,data['value'],data.get('unit',None))
    else: return _validated_quantity_2(itemName, item,value=data,unit=None)


class _PathEntry(pydantic.BaseModel):
    model_config = ConfigDict(frozen=True)

    attr: str
    index: Optional[int]=None
    multiindex: Optional[List[int]]=None
    slice: Optional[Tuple[Optional[int],Optional[int],Optional[int]]]=None
    filter: Optional[str]=None

    def hasSubscript(self):
        'Has index or slice'
        return not (self.index is None and self.multiindex is None and self.slice is None)
    def isPlain(self):
        'No subscript or plain index (cannot exapand to multiple paths)'
        return (self.multiindex is None and self.slice is None)
    def subscript(self):
        if not self.hasSubscript(): return ''
        if self.index is not None: return f'[{self.index}]'
        elif self.multiindex is not None:
            # trailing comma to distinguish from plain index
            if len(self.multiindex)==1: return f'[{self.multiindex[0]},]'
            return f'{",".join([str(i) for i in self.multiindex])}'
        else:
            assert self.slice is not None
            s0,s1,s2=self.slice
            return f'[{"" if s0 is None else s0}:{"" if s1 is None else s1}{"" if s2 is None else ":"+str(s2)}]'
    def to_str(self): return self.attr+self.subscript()
    def apply_indexing(self,*,obj,klass,item):
        '''
        Returns
        * single-item list for scalar (no subscript)
        * single-item list for lists (index subscript)
        * list resulting from multiindex
        * list resulting from slicing (possibly empty, slice subscript)
        '''
        scalar=(len(item.shape)==0)
        assert item.link is not None
        val=obj[self.attr]
        if not self.hasSubscript():
            if not scalar: raise IndexError(f'{klass}.{self.attr} is a list, but was not subscripted (slice with [:] to select the entire list).')
            ret=[val]
        else:
            if scalar: raise IndexError(f'{klass}.{self.attr} is scalar but is indexed with {self.subscript()}')
            if self.index is not None: ret=[val[self.index]]
            elif self.multiindex is not None: ret=[val[i] for i in self.multiindex]
            else:
                assert self.slice is not None
                ret=val[slice(*self.slice)]
        return ret

def _parse_path(path: str) -> [_PathEntry]:
    '''
    Parses path *p* in dot notation, returning list of _PathEntry. For example:

    dot[1].not.ation[::-1] → [_PathEntry(attr='dot',index=1),_pathEntry(attr='not'),_PathEntry(attr='ation',slice=(None,None,-1))]
    '''
    import parsy as P
    if path=='' or path is None: return []

    none=P.string('').result(None)
    dec=P.regex('[+-]?[0-9]+').map(int).desc('decimal integer')
    dec_none=(dec|none).desc('possibly-empty-decimal')
    colon,comma,dot,pipe=P.string(':'),P.string(','),P.string('.'),P.string('|')
    lbrack,rbrack=P.string('['),P.string(']')

    balanced=P.forward_declaration()
    bracketed=P.seq(lbrack,balanced,rbrack).concat() # concat as string, don't need component access
    plain=P.regex(r'[^[\]]+') # any string without []
    balanced.become((plain|bracketed).many().concat().desc('balanced-expression'))

    # subscript
    index=dec.map(int).tag('index')
    multiindex=((dec<<comma).times(1,float('inf'))+dec.times(0,1)).tag('multiindex')
    slice=(dec_none).sep_by(colon,min=2,max=3).tag('slice')
    filter=((pipe>>balanced)|none).tag('filter')
    subscript=(lbrack>>P.seq(slice|multiindex|index,filter)<<rbrack).combine_dict(dict)
    # identifier
    attr=P.regex('[a-zA-Z_][a-zA-Z_0-9]*')

    def mk_dotpath(vv):
        def mk_entry(v):
            d={'attr':v['attr']}|dict(v['sub'] if v['sub'] is not None else {})
            # expand 2-tuple slice to 3-tuple
            if 'slice' in d and len(d['slice'])==2: d['slice']=d['slice']+[None]
            return _PathEntry(**d)
        return [mk_entry(v) for v in vv]
    # dot-separated identifier with optional subscript
    dotpath=P.seq(attr=attr,sub=subscript|none).sep_by(dot).map(mk_dotpath)

    return dotpath.parse(path)


def _unparse_path(path: [(str,Optional[int])]):
    return '.'.join([ent.to_str() for ent in path])

@pydantic.validate_call(config=dict(arbitrary_types_allowed=True))
def _quantity_to_dict(q: Union[np.ndarray,au.Quantity]) -> dict: 
    if isinstance(q,au.Quantity): return {'value':q.value.tolist(),'unit':str(q.unit)}
    return {'value':q.tolist()}

@pydantic.dataclasses.dataclass
class _ResolvedPath(object):
    #class Config:
    #    arbitrary_types_allowed = True
    obj: typing.Any
    type: str
    id: str
    tail: List[_PathEntry]
    parent: Optional[str]

@pydantic.dataclasses.dataclass
class _ResolvedPaths(object):
    paths: List[_ResolvedPath]
    # path only contained no or plain indices (no expansion to multiple paths, such as slices)
    isPlain: bool
    # support iteration over the object
    def __len__(self): return len(self.paths)
    def __getitem__(self,ix): return self.paths[ix]

def _resolve_path_head(db: str, type: str, id: str, path: Optional[str]) -> _ResolvedPaths:
    '''
    Resolves path head, descending as far as it can get. Returns list of paths resolved

    Each element of the path naming a link is followed to the linked entity (or entities, for
    subscripts selecting several items); the remaining elements (a value attribute) are left in
    the *tail* of the resolved path. A filter (``attr[sel|filter]``) is evaluated on each selected
    linked entity, where it is written, and drops the entities for which it is false.

    :param str db: EDM database
    :param str type: type of the entity the path starts from
    :param str id: ID of that entity
    :param str path: dot-notation path; empty or ``None``: the entity itself
    :return: the resolved paths; *isPlain* if the path cannot address several items (no multi-index,
        slice or filter), in which case there is exactly one
    :raises AttributeError: for an attribute not in the schema
    :raises IndexError: for a list of links not subscripted, or a single link subscripted
    :raises RuntimeError: if a filter raises an exception
    :raises ValueError: if a filter does not give a boolean or an integer, or is applied to a value
    '''
    import asteval
    def _filter_links(*,ent,klass,links):
        'Keep the IDs of *links* (entities of type *klass*) whose entity satisfies the filter of *ent*.'
        ret=[]
        for link in links:
            proxy=DbAttrProxy(DB=db,klass=klass,id=link)
            aeval=asteval.Interpreter()
            aeval.symtable|=proxy._self_dict()
            pred=aeval(ent.filter)
            # error during evaluation; raise the first exception and ignore the rest
            if len(aeval.error)>0:
                raise RuntimeError(f'{db}:{klass}:{link}: filter raise exception(s):\n'+'\n'.join(['\n'.join(e.get_error()) for e in aeval.error]))
            if not isinstance(pred,(bool,np.bool_,int)): raise ValueError(f'{db}:{klass}:{link}: filters must return bool, np.bool_ or int, but "{ent.filter}" returned {pred.__class__.__module__}.{pred.__class__.__name__} (value {pred}).')
            if bool(pred): ret.append(link)
        return ret
    def _descend(*,klass,dbId,path,level,parentId,resolved):
        klassSchema,rec=GG.db_get_schema_object(db,klass,dbId)
        obj=_db_rec_to_api_value__obj(klass,klassSchema,rec,parent=parentId)
        obj|=rec
        # pprint(obj)
        import attrdict
        obj=attrdict.AttrDict(obj)
        # terminate recursion here
        if len(path)==0:
            resolved+=[_ResolvedPath(obj=obj,type=klass,id=dbId,tail=[],parent=None if level==0 else parentId)]
            return
        assert len(path)>0
        ent=path[0]
        if ent.attr not in klassSchema: raise AttributeError(f'{klass}.{ent.attr}: no such attribute (hint: {klass} defines: {", ".join(klassSchema.keys())}).')
        item=klassSchema[ent.attr]
        if item.link is not None:
            links=ent.apply_indexing(obj=obj,klass=klass,item=item)
            # the filter selects among the linked entities, where it is written
            if ent.filter is not None: links=_filter_links(ent=ent,klass=item.link,links=links)
            for link in links: _descend(klass=item.link,dbId=link,path=path[1:],level=level+1,parentId=dbId,resolved=resolved)
        else:
            if ent.filter is not None: raise ValueError(f'{klass}.{ent.attr}: filters select among linked entities; {ent.attr} is a value.')
            resolved+=[_ResolvedPath(obj=obj,type=klass,id=dbId,tail=path,parent=parentId)]
        return
    resolved=[]
    parsed_path=_parse_path(path)
    _descend(klass=type,dbId=id,path=parsed_path,level=0,parentId=None,resolved=resolved)
    # a filter may drop the item of a plain index: the result is then a list, as for wildcards
    isPlain=all([ent.isPlain() and ent.filter is None for ent in parsed_path])
    assert len(resolved)==1 or not isPlain
    return _ResolvedPaths(paths=resolved,isPlain=isPlain)


class DbAttrProxy(object):
    '''Proxy attribute access for database entries, for use with expression evaluation.'''
    def __init__(self,DB,klass,id):
        self.DB,self.klass,self.id=DB,klass,id
        self.schema,self.vals=GG.db_get_schema_object(self.DB,self.klass,self.id)
    def __getattr__(self,attr):
        if attr not in self.schema: raise AttributeError(f'{self.klass}.{attr}: no such attribute.')
        item=self.schema[attr]
        if attr not in self.vals: raise ValueError(f'{self.klass}.{attr}: exists in schema but absent from database (id={self.id}).')
        val=self.vals[attr]
        if attr=='meta': return attrdict.AttrDict(val)
        if item.link is None:
            # TODO: preprocess values?
            # e.g. wrap dicts as attrdict.AttrDict, or convert to astropy.Quantity etc.
            return val
        else:
            # handle links
            scalar=(len(item.shape)==0)
            if scalar: return DbAttrProxy(DB=self.DB,klass=item.link,id=val)
            else: return [DbAttrProxy(DB=self.DB,klass=item.link,id=v) for v in val]
    def __dir__(self):
        return self.schema.keys()
    def __repr__(self):
        return f'<{self.klass} proxy: DB={self.DB} dbId={self.id}>'
    def _self_dict(self):
        'Returns self dictionary, for populating top-level namespace'
        return dict([(k,self.__getattr__(k)) for k in self.schema.keys() if k in self.vals])


@pydantic.dataclasses.dataclass
class _LinkTracker:
    nodes: Set[str]=pydantic.dataclasses.Field(default_factory=set)
    edges: Set[Tuple[str,str]]=pydantic.dataclasses.Field(default_factory=set)

@api_router.get('/EDM/{db}/{type}/{id}/graph', tags=["EDM"])
@_edm_http_errors
def _make_link_digraph(db: str, type: str, id:str, debug:bool=False, current_user: User_Model = Depends(get_current_authenticated_user)) -> Tuple[Set[str],Set[Tuple[str,str]]]:
    """
    Graph of the entities reachable from entity *id* of type *type* through links.

    Returns ``[nodes, edges]``: the IDs of the entities (*id* included; an entity linked several times
    is one node) and the ``[from, to]`` ID pairs, one for every link. With *debug*, each node is the
    type and the ID separated by a newline (for plotting).
    """
    def _nd(k,i): return (f'{k}\n{i}' if debug else i)
    def _descend(klass,dbId,linkTracker):
        klassSchema,obj=GG.db_get_schema_object(db,klass,dbId)
        linkTracker.nodes.add(_nd(klass,dbId))
        for key,val in obj.items():
            if key=='_id' or key=='meta': continue
            item=klassSchema[key]
            if item.link is None: continue
            def _handle_link(*,obj,index,i=item,key=key):
                linkTracker.edges.add((_nd(klass,dbId),_nd(i.link,obj)))
                _descend(i.link,obj,linkTracker)
            _apply_link(item,val,_handle_link)
    tracker=_LinkTracker()
    _descend(klass=type,dbId=id,linkTracker=tracker)
    return (tracker.nodes,tracker.edges)

##
## schema POST, GET
## 
@api_router.post('/EDM/{db}/schema', tags=["EDM"])
@_edm_http_errors
def dms_api_schema_post(db: str, schema: SchemaSchema, force:bool=False, dry_run:bool=False, current_user: User_Model = Depends(get_current_authenticated_user)):
    """
    Set the EDM schema of the database *db* (the database is created if it does not exist).

    The body maps each entity type to its attributes,
    ``{"<Type>": {"<attribute>": {"dtype": ..., "unit": ..., "shape": ..., "link": ..., "implicit": ...}}}``.
    It is validated (units known to astropy, links to defined types, ...), and the attribute ``meta`` is
    added to every type. An existing schema is replaced only with *force*; the stored entities are
    neither converted nor checked against the new schema. The schema is cached by the API process.

    Setting a schema needs administrator rights. The databases of MuPIF DB itself and the system
    databases of MongoDB cannot be used, nor entity types named ``schema`` or ``blob`` or names MongoDB
    cannot use for collections (``$``, a ``system.`` prefix).

    With *dry_run*, the schema is only validated, as for saving it, and returned as it would be stored
    (with ``meta`` and every key); nothing is stored and no administrator rights are needed. An invalid
    request body (e.g. an unknown unit) is refused with 422, other problems with 400.
    """
    if db in _EDM_RESERVED_DBS: raise ValueError(f'{db} cannot be an EDM database.')
    if (bad:=_EDM_RESERVED_TYPES & set(schema.root.keys())): raise ValueError(f'Reserved entity type names: {", ".join(sorted(bad))}.')
    if (bad:=[t for t in schema.root.keys() if '$' in t or t.startswith('system.') or t == '']):
        raise ValueError(f'Entity type names MongoDB cannot use for collections: {", ".join(repr(t) for t in bad)}.')
    if dry_run: return json.loads(schema.json())
    if not current_user.rights_admin:
        raise HTTPException(status_code=403, detail="Setting an EDM schema needs administrator rights.")
    coll=GG.db_get(db)['schema']
    if (s:=coll.find_one()) is not None and not force: raise ValueError('Schema already defined (use force=True if you are sure).')
    if s is not None: coll.delete_one(s)
    coll.insert_one(json.loads(schema.json()))
    GG.schema_invalidate_cache()

@api_router.get('/EDM/{db}/schema', tags=["EDM"])
@_edm_http_errors
def dms_api_schema_get(db: str, include_id:bool=False, current_user: User_Model = Depends(get_current_authenticated_user)):
    """
    The EDM schema of the database *db*, with the attribute ``meta`` added to every type.
    *include_id* is for internal use.
    """
    return GG.schema_get(db,include_id=include_id)

@api_router.get('/EDM/{db}/schema/graphviz', tags=["EDM"])
@_edm_http_errors
def dms_api_schema_graphviz(db: str, current_user: User_Model = Depends(get_current_authenticated_user)):
    """
    The EDM schema of the database *db* as a Graphviz digraph (DOT source, as a string): a record node
    for each entity type, listing its attributes (dtype, shape, unit), and an edge for each link.
    Render it e.g. with ``dot -Tsvg``.
    """
    return _schema_graphviz(GG.schema_get(db,include_id=False).root)

@api_router.get('/EDM/{db}/schema/usage', tags=["EDM"])
@_edm_http_errors
def dms_api_schema_usage(db: str, current_user: User_Model = Depends(get_current_authenticated_user)) -> dict:
    """
    What the stored data of the EDM database *db* use of its schema (e.g. before the schema is replaced).

    Returns ``{"types": {<type>: {"entities", "large", "attributes", "unknownAttributes"}},
    "collectionsWithoutType": {<collection>: <documents>}}``: for every entity type of the schema, the number
    of stored entities, of large ones (stored in GridFS: their attributes are not counted), the number of
    entities storing each attribute of the schema, and the attributes stored but not in the schema (entities
    storing them cannot be read), with their counts; and the collections with data but no entity type in the
    schema (except the schema and the GridFS collections).
    """
    _edm_check_db(db)
    sch = GG.schema_get(db).root
    database = GG.db_get(db)
    internal = {'_id', 'meta', '__gridfs_file__'}
    types = {}
    for t, attrs in sch.items():
        coll = database[t]
        stored = {d['_id']: d['n'] for d in coll.aggregate([
            {'$project': {'kv': {'$objectToArray': '$$ROOT'}}},
            {'$unwind': '$kv'},
            {'$group': {'_id': '$kv.k', 'n': {'$sum': 1}}}])}
        types[t] = {
            'entities': coll.count_documents({}),
            'large': stored.get('__gridfs_file__', 0),
            'attributes': {a: stored.get(a, 0) for a in attrs if a not in internal},
            'unknownAttributes': {k: n for k, n in stored.items() if k not in attrs and k not in internal},
        }
    others = {}
    for name in database.list_collection_names():
        if name in sch or name == 'schema' or name.startswith('fs.') or name.startswith('system.'): continue
        if (n := database[name].estimated_document_count()) > 0: others[name] = n
    return {'types': types, 'collectionsWithoutType': dict(sorted(others.items()))}


def _schema_graphviz(sch: Dict[str,Dict[str,ItemSchema]]) -> str:
    '''
    Graphviz (DOT) digraph of an EDM schema: a record node for each entity type, with a field for
    each attribute (``name: dtype[shape] (unit)`` for values, ``name[shape] → Type`` for links),
    and an edge from each link attribute to the linked type (crow's foot for lists of links). The
    attribute ``meta``, present in every type, is left out.

    :param sch: the schema, entity type → attribute name → :class:`ItemSchema`
    :return: DOT source
    '''
    def esc(s) -> str:
        'Escape the characters with a meaning in record labels and DOT strings.'
        return re.sub(r'([{}|<>"\\])',r'\\\1',str(s))
    def shapeStr(item: ItemSchema) -> str:
        return ('['+'×'.join([str(d) for d in item.shape])+']') if item.shape else ''
    nodes,edges=[],[]
    for klass,attrs in sch.items():
        fields=[f'<_head> {esc(klass)}']
        for i,(name,item) in enumerate(attrs.items()):
            if name=='meta': continue
            # port of the field: the attribute name, unless it has characters ports cannot have
            port=name if re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*',name) else f'_attr{i}'
            if item.link is not None:
                fields.append(f'<{port}> {esc(name)}{esc(shapeStr(item))} → {esc(item.link)}')
                edges.append(f'   "{esc(klass)}":"{port}" -> "{esc(item.link)}":"_head"'+(' [arrowhead="crow"]' if item.shape else '')+';')
            else:
                unit=f' ({item.unit})' if item.unit is not None else ''
                fields.append(f'<{port}> {esc(name)}: {esc(item.dtype)}{esc(shapeStr(item))}{esc(unit)}')
        nodes.append(f'   "{esc(klass)}" [label="{"|".join(fields)}"];')
    return '\n'.join(['digraph g {','   graph [rankdir="LR"];','   node [shape="record"];']+nodes+edges+['}'])+'\n'

@pydantic.dataclasses.dataclass
class _ObjectTracker:
    path2id: dict=pydantic.dataclasses.Field(default_factory=dict)
    id2path: dict=pydantic.dataclasses.Field(default_factory=dict)
    def path2key(self,path):
        return tuple([e.to_str() for e in path])
    def add_tracked_object(self,path,id):
        self.path2id[self.path2key(path)]=id
        self.id2path[id]=tuple(path)
    def resolve_relpath_to_id(self,*,relpath,curr):
        '''
        ID of an object created earlier, given by a relative path.

        Each leading dot of *relpath* ascends one level from *curr* (dots beyond the top-level
        object are ignored); the rest, in dot notation with plain indices only (e.g.
        ``beam.cs.rve.materials[1]``), descends from there.

        :param str relpath: the relative path, e.g. ``"...beam.cs.rve"``
        :param list[_PathEntry] curr: path (from the top-level object) of the object holding the link
        :return: ID of the object
        :raises ValueError: if the path is not valid dot notation, or selects several objects
        :raises RuntimeError: if no object was created at that path (yet)
        '''
        rest=relpath.lstrip('.')
        dots=len(relpath)-len(rest)
        tail=_parse_path(rest)
        if any([not ent.isPlain() or ent.filter is not None for ent in tail]): raise ValueError(f'Relative path "{relpath}" may use plain indices only.')
        where=list(curr[:max(len(curr)-dots,0)])+tail
        key=self.path2key(where)
        if key not in self.path2id: raise RuntimeError(f'Unable to resolve "{relpath}" relative to "{_unparse_path(curr)}" (known objects: {" ".join([".".join(p) for p in self.path2id.keys()])})')
        return self.path2id[key]
    def resolve_id_to_relpath(self,*,id,curr):
        '''
        Relative path to an object met before, as understood by :meth:`resolve_relpath_to_id`.

        The path always starts at the top-level object: one dot for each level of *curr* (at least
        enough to get there), then the full path of the object.

        :param str id: ID of the object
        :param list[_PathEntry] curr: path (from the top-level object) of the link being written
        :return: the relative path, or ``None`` if the object was not met before
        '''
        abspath=self.id2path.get(id,None)
        if abspath is None: return None
        return len(curr)*'.'+_unparse_path(abspath)

def _api_value_to_db_rec__attr(item,val,prefix):
    'Convert API value to the DB record (for attribute)'
    assert item.link is None
    # print(f'{prefix=} {item=} {len(str(val))=}')
    for k,v in item.implicit.items():
        if k not in val: continue
        if val[k]!=v: raise ValueError(f'{prefix}: implicit field {k} has different value in schema and data ({v} vs. {val[k]})')
        del val[k]
    if item.dtype=='str':
        s=StrModel.model_validate(val)
        s.schema_check(prefix,item)
        return s.model_dump()
    elif item.dtype=='bytes': return BytesModel.model_validate(val).model_dump()
    elif item.dtype=='object':
        return json.loads(json.dumps(val))
    elif item.is_a_quantity():
        q=_validated_quantity(prefix,item,val)
        ret=_quantity_to_dict(q)
        return ret
    else: raise NotImplementedError(f'{prefix}: unable to convert API data to database record?? {item=}')

def _api_value_to_db_rec__obj(data, klass, klassSchema):
    'Convert API value to DB record, without attribute (for objects)'
    ret={}
    # transfer selected metadata to the new object, if any
    # data contains metadata if it is a dump from an existing instance
    meta=ret['meta']=data.pop('meta',{})
    if 'id' in meta:
        meta['upstream']=meta.pop('id')
    return ret

def _db_rec_to_api_value__attr(item, dbrec, prefix):
    'Convert DB record to API value (for attribute)'
    assert item.link is None
    # print(prefix,item)
    for k,v in item.implicit.items():
        if k not in dbrec: 
            dbrec[k]=v
        else: # this should not happen, but be permissive to account for older implementaiton with bug
            log.warning('{prefix}: implicit key "{k}" spuriously saved in DB')
            if dbrec[k]!=v: raise ValueError(f'{prefix}: implicit key "{k}" has different value between schema and a spurious copy in the database.')
    if item.dtype=='str':
        if isinstance(dbrec,str): return {'value':dbrec} # backward-compat line, can be safely removed later
        return dbrec
    elif item.dtype=='bytes': return dbrec
    elif item.dtype=='object': return dbrec
    elif item.is_a_quantity():
        return dbrec
    else: raise NotImplementedError(f'{prefix}: unable to convert record to API data?? {item=}')

def _db_rec_to_api_value__obj(klass,klassSchema,rec:dict,parent):
    'Convert DB record to API value, without any attributes (for objects)'
    ret={}
    meta=ret['meta']=rec.pop('meta',{})
    meta|=dict(id=str(rec.pop('_id')),type=klass)
    if parent is not None: meta['parent']=parent
    return ret



class PatchData(pydantic.BaseModel):
    path: str
    data: Union[List[Dict[str,Any]],Dict[str,Any]]

@api_router.patch('/EDM/{db}/{type}/{id}', tags=["EDM"])
@_edm_http_errors
def dms_api_object_patch(db:str, type:str, id:str,patchData:PatchData, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease_if_given)):
    """
    Set attributes of the entities addressed by a dot-notation path from entity *id* of type *type*.

    The body is ``{"path": ..., "data": ...}``. The path ends with a value attribute or ``meta``
    (e.g. ``beam.length``); only whole attributes are set, links cannot be changed. For a path without
    wildcards *data* is one value, e.g. ``{"value": 0.005, "unit": "km"}``; for a path with wildcards
    (slices, multi-indices), a list of values, one for each path it resolves to, in the same order.
    Values are validated against the schema and quantities converted to its unit; ``meta`` is merged
    with the given dictionary instead of replaced.

    A workflow sends its lease in the header ``X-MupifDB-Lease``: the write is refused (409) if the
    lease is no longer current. Requests without the header are not checked.
    """
    path,data=patchData.path,patchData.data
    RR=_resolve_path_head(db=db,type=type,id=id,path=path)

    # validate inputs
    if RR.isPlain:
        if not isinstance(data,dict): raise ValueError(f'Patch data must be dict for plain (non-wildcard) paths (not a {data.__class__.__name__}).')
        data=[data]
    elif not isinstance(data,list): raise ValueError(f'Patch data must be a list for wildcard paths (not a {data.__class__.__name__}).')
    if len(RR)!=len(data):
        raise ValueError(f'Resolved patch paths and data length mismatch: {len(RR)} paths, {len(data)} data.')

    # write the data now
    for R,dat in zip(RR,data):
        if len(R.tail)==0: raise ValueError('Objects cannot be patched (only attributes can)')
        if len(R.tail)>1: raise ValueError(f'Path {path} has too long tail ({_unparse_path(R.tail)}).')
        ent=R.tail[0]
        if ent.hasSubscript(): raise ValueError(f'Path {path} indexes an attribute (only whole attribute can be set, not its components).')
        item=GG.schema_get_type(db,R.type)[ent.attr]
        assert item.link is None
        rec=_api_value_to_db_rec__attr(item,dat,f'{R.type}:{path}')
        if ent.attr=='meta': rec=R.obj['meta']|dat
        GG.db_set_attr(db,R.type,R.id,ent.attr,rec)


@api_router.post('/EDM/{db}/{type}', tags=["EDM"])
@_edm_http_errors
def dms_api_object_post(db: str, type:str, data:dict, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease_if_given)) -> str:
    """
    Create an entity of type *type* in the database *db*, with nested entities; returns its ID.

    The body gives the attributes of the entity; any may be omitted, unknown ones are an error. Values
    are validated against the schema and quantities converted to its unit. A link is given as

    * a dictionary: a new entity of the linked type is created from it;
    * the ID of an existing entity;
    * a relative path to an entity created earlier in the same request, e.g. ``"...beam.cs"``: each
      leading dot ascends one level from the entity holding the link (dots beyond the root are
      ignored), the rest descends from there.

    A list of links (``shape: [-1]``) is a list of these. ``meta`` may be given with any metadata; its
    ``id``, if present (a dump of an existing entity), is stored as ``upstream``. The lease header is
    checked as for PATCH.
    """
    def _new_object(klass,dta,path,tracker):
        klassSchema=GG.schema_get_type(db,klass)
        rec=_api_value_to_db_rec__obj(dta,klass,klassSchema)
        for key,val in dta.items():
            if not key in klassSchema: raise AttributeError(f'Invalid attribute {klass}.{key} (hint: {klass} defines: {", ".join(klassSchema.keys())}).')
            item=klassSchema[key]
            if item.link is not None:
                if len(item.shape)>0 and not isinstance(val,list): raise ValueError(f'{klass}.{key} should be list (not a {val.__class__.__name__}).')
                def _handle_link(*,obj,index,key=key,path=path):
                    if _is_object_id(obj): return obj
                    elif isinstance(obj,dict):
                        return _new_object(item.link,obj,path+[_PathEntry(attr=key,index=index)],tracker)
                    elif isinstance(obj,str):
                        # relative path to an object already created, resolve it...
                        return tracker.resolve_relpath_to_id(relpath=obj,curr=path)
                    else: raise ValueError('{klass}.{key}: must be dict, object ID or relative path (not a {obj.__class__.__name__})')
                rec[key]=_apply_link(item,val,_handle_link)
            else:
                rec[key]=_api_value_to_db_rec__attr(item,val,f'{klass}.{key}')
        import pympler.asizeof
        # size of this entity only (nested entities are stored separately, by the recursion above)
        dataSz=pympler.asizeof.asizeof(rec)
        # dataSz is about 3× more than the resulting BSON document (for numerical data at least)
        # so use that as an estimate; 20MB or more (about 6MB or more worth of BSON) will be
        # stored in gridfs transparently
        if dataSz>20*(1<<20):
            rawBson=bson.raw_bson.RawBSONDocument(bson.encode(rec))
            log.warning(f'large data: pympler.asizeof {dataSz/(1<<20):.1f} MB, BSON {len(rawBson.raw)/(1<<20):.1f} MB')
            fs=gridfs.GridFS(GG.db_get(db))
            gridId=str(fs.put(rawBson.raw))
            # meta is kept in the stub as well, so that entities can be listed and found by it
            ins=GG.db_get(db)[klass].insert_one({'__gridfs_file__':gridId,'meta':rec.get('meta',{})})
        else:
            # it would be better to insert_one(rawBson), since rec has to be re-encoded as BSON;
            # but then the ID returned is None :/
            ins=GG.db_get(db)[klass].insert_one(rec)
        idStr=str(ins.inserted_id)
        tracker.add_tracked_object(path,idStr)
        return idStr
    return _new_object(type,data,path=[],tracker=_ObjectTracker())


@api_router.post('/EDM/{db}/blob/upload', tags=["EDM"])
@_edm_http_errors
def dms_api_blob_upload(db: str, blob: fastapi.UploadFile, current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease_if_given)) -> str:
    """
    Store a file (multipart form field ``blob``) in the GridFS of the database *db*; returns its ID.

    Entities refer to stored files by ID, e.g. by an ``object`` attribute ``{"FileID": "<ID>"}``. The
    lease header is checked as for PATCH.
    """
    _edm_check_db(db)
    fs = gridfs.GridFS(GG.db_get(db))
    return str(fs.put(blob.file, filename=blob.filename))


@api_router.get('/EDM/{db}/blob/{uid}', tags=["EDM"])
@_edm_http_errors
def dms_api_blob_get(db: str, uid: str, tdir=Depends(get_temp_dir), current_user: User_Model = Depends(get_current_authenticated_user)):
    """
    Download the file *uid* stored by ``blob/upload``, with its original name in the
    ``Content-Disposition`` header.
    """
    _edm_check_db(db)
    fs = gridfs.GridFS(GG.db_get(db))
    foundfile = fs.get(bson.objectid.ObjectId(uid))
    wfile = io.BytesIO(foundfile.read())
    fn = foundfile.filename
    return fastapi.responses.StreamingResponse(wfile, headers={"Content-Disposition": "attachment; filename=" + fn})

    # 'Streaming blob download'
    # fs=gridfs.GridFS(GG.db_get(db))
    # def iterfile():
    #     yield from fs.get(bson.objectid.ObjectId(id))
    # return fastapi.responses.StreamingResponse(iterfile(),media_type="application/octet-stream")


@api_router.get(
    '/EDM/{edmDb}/{type}/{id}/executions_using_entity',
    tags=["EDM"],
    response_model=models.IdsCollectionResponse
)
def dms_api_get_executions_using_entity(
    edmDb: str,
    type: str,
    id: str,
    page: int = 1,
    pageSize: int = 100,
    current_user: User_Model = Depends(get_current_authenticated_user)
) -> models.IdsCollectionResponse:
    """
    IDs of the executions which use entity *id* (of type *type*, in the EDM database *edmDb*) as an
    input root: an ``EDMMapping`` of the execution refers to it (by ``id`` or in ``ids``) and creates
    nothing (no ``createFrom`` or ``createNew``). Newest first, one page at a time.
    """
    
    query = {
        "EDMMapping": {
            "$elemMatch": {
                "DBName": edmDb,
                "EDMEntity": type,
                "$or": [
                    {"id": id},
                    {"ids": id}
                ],
                "createNew": {"$in": [None]},
                "createFrom": {"$in": [None]}
            }
        }
    }

    total_count = db.WorkflowExecutions.count_documents(query)

    cursor = (
        db.WorkflowExecutions
        .find(query, {"_id": 1})
        .sort("CreatedDate", -1)
        .skip((page - 1) * pageSize)
        .limit(pageSize)
    )

    execution_ids = [str(doc["_id"]) for doc in cursor]

    return models.IdsCollectionResponse(
        collection=execution_ids,
        pagination=models.Pagination_Model(
            page=page,
            pageSize=pageSize,
            totalCount=total_count
        )
    )


#
# FIXME: paths is a space-delimited array
#
@api_router.get('/EDM/{db}/{type}/{id}/safe-links', tags=["EDM"])
@_edm_http_errors
def dms_api_path_safe_links(db:str, type:str, id:str, paths:str='', debug:bool=False, current_user: User_Model = Depends(get_current_authenticated_user)) -> List[str]:
    """
    IDs of the entities reachable from entity *id* which a clone can share instead of copying, given
    the attributes which will be written into the clone.

    *paths* is a space-separated list of dot-notation paths, relative to entity *id*, of the
    attributes to be modified. The result is every entity of the link graph (see ``graph``) which is
    not on a path from *id* to an entity holding one of these attributes; pass it as *shallow* to
    ``clone``. With *debug*, each ID is preceded by the type and a newline (for plotting).
    """
    # collect leaf IDs of modification paths
    modIds=set()
    for p in paths.split():
        RR=_resolve_path_head(db,type,id,p)
        for R in RR:
            modIds.add(f'{R.type}\n{R.id}' if debug else R.id)
    #print(f'{modIds=}')
    # create directed graph of the current object
    nodes,edges=_make_link_digraph(db,type,id,debug=debug)
    import networkx as nx
    G=nx.DiGraph()
    G.add_nodes_from(nodes)
    G.add_edges_from(edges)
    assert nx.is_weakly_connected(G)
    # collect IDs of all objects leading to modified IDs
    viaIds=set()
    for modId in modIds:
        for p in nx.all_simple_paths(G,(f'{type}\n{id}' if debug else id),modId):
            #print(f'{p=}')
            viaIds.update(p)
    # return IDs which are not on path to modifications
    ret=nodes-viaIds
    return list(ret)


@api_router.get('/EDM/{db}/{type}/{id}/clone', tags=["EDM"])
@_edm_http_errors
def dms_api_path_clone_get(db:str,type:str,id:str,shallow:str='', current_user: User_Model = Depends(get_current_authenticated_user), _lease=Depends(require_lease_if_given)) -> str:
    """
    Copy entity *id* of type *type* together with the entities reachable from it; returns the ID of
    the copy.

    All reachable entities are copied except those listed in *shallow* (space-separated IDs, usually
    from ``safe-links``), which the copy links to instead. An entity linked several times is copied
    once, so it stays shared within the copy. Each copied entity has ``meta.upstream``, the ID of its
    original. The lease header is checked as for PATCH.
    """
    dump=dms_api_path_get(db=db,type=type,id=id,path=None,max_level=-1,tracking=True,meta=True,shallow=shallow)
    return dms_api_object_post(db=db,type=type,data=dump)

#
# FIXME: shallow is space-delimited list
#
@api_router.get('/EDM/{db}/{type}/{id}', tags=["EDM"])
@_edm_http_errors
def dms_api_path_get(db:str,type:str,id:str,path: Optional[str]=None, max_level:int=-1, tracking:bool=False, meta:bool=True, shallow:str='', current_user: User_Model = Depends(get_current_authenticated_user)) -> typing.Union[dict,List[dict]]:
    """
    Read entity *id* of type *type*, or the data a dot-notation *path* addresses from it.

    Without *path*, or for a path ending at an entity, the result is the entity: a dictionary of its
    value attributes and, recursively, its linked entities, with ``meta`` holding its ``id`` and
    ``type`` (and ``parent``, the entity it was reached from). A path ending with a value attribute
    returns the value, e.g. ``{"value": 2.5, "unit": "m"}`` (quantities in the unit of the schema).
    A path without wildcards gives one result; a path with wildcards (slices, multi-indices, e.g.
    ``csState[:].bendingMoment``) gives a list.

    Options for entities:

    * *max_level*: follow links only to this depth (``0``: the entity alone, without its links);
      negative: no limit;
    * *tracking*: an entity met again is given as the relative path to its first occurrence (e.g.
      ``".beam.cs"``) instead of being repeated;
    * *meta*: include ``meta`` (the default);
    * *shallow*: space-separated IDs of entities given as their ID instead of expanded.
    """
    def _get_object(klass,dbId,parentId,path,tracker):
        if tracker and (p:=tracker.resolve_id_to_relpath(id=dbId,curr=path)): return p
        if max_level>=0 and len(path)>max_level: return {}
        klassSchema,obj=GG.db_get_schema_object(db,klass,dbId)
        # creates API value skeleton (meta etc), without attributes
        ret=_db_rec_to_api_value__obj(klass,klassSchema,obj,parentId)
        if not meta: ret.pop('meta')
        for key,val in obj.items():
            if key in ('_id','meta'): continue
            if not key in klassSchema: raise AttributeError(f'Invalid stored attribute {klass}.{key} (not in schema).')
            item=klassSchema[key]
            if item.link is not None:
                if len(path)==max_level: continue
                def _resolve(*,obj,index,i=item,key=key):
                    # print(f'{i.link} {obj=} {shallow_=}')
                    if obj in shallow_: return obj
                    return _get_object(i.link,obj,parentId=dbId,path=path+[_PathEntry(attr=key,index=index)],tracker=tracker)
                ret[key]=_apply_link(item,val,_resolve)
            else:
                ret[key]=_db_rec_to_api_value__attr(item,val,f'{klass}.{key}')
        if tracker: tracker.add_tracked_object(path,dbId)
        return ret
    shallow_=set(shallow.split())
    # print(f'{shallow_=}')
    # print(f'{id=}')
    RR=_resolve_path_head(db=db,type=type,id=id,path=path)
    ret=[]
    for R in RR:
        if len(R.tail)==0:
            obj=_get_object(R.type,R.id,parentId=R.parent,path=[],tracker=_ObjectTracker() if tracking else None)
            ret.append(obj)
            continue
        # the result is an attribute which is yet to be obtained from the object
        if len(R.tail)>1: raise ValueError(f'Path {path} has too long tail ({_unparse_path(R.tail)}).')
        ent=R.tail[0]
        if ent.index is not None: raise ValueError(f'Path {path} indexes an attribute (indexing is only allowed within link array)')
        item=GG.schema_get_type(db,R.type)[ent.attr]
        assert item.link is None
        ret.append(_db_rec_to_api_value__attr(item,R.obj[ent.attr],f'{R.type}.{ent.attr}'))
    # print(f'{path=} {RR.isPlain=} {len(ret)=}')
    return (ret[0] if RR.isPlain else ret)


@api_router.get('/EDM/', tags=["EDM"])
@_edm_http_errors
def dms_api_db_list(current_user: User_Model = Depends(get_current_authenticated_user)) -> List[str]:
    """
    The EDM databases: the MongoDB databases with an EDM schema (a ``schema`` collection), except the database of
    MuPIF DB itself and the system databases, sorted by name. Used by tools choosing a database (e.g. the EDM
    editor).
    """
    return sorted(name for name in client.list_database_names()
        if name not in _EDM_RESERVED_DBS and 'schema' in client[name].list_collection_names())


@api_router.get('/EDM/{db}', tags=["EDM"])
@_edm_http_errors
def dms_api_type_list(db: str, current_user: User_Model = Depends(get_current_authenticated_user)):
    """
    The entity types defined by the schema of the database *db*.
    """
    return list(GG.schema_get(db).model_dump().keys())


@api_router.get('/EDM/{db}/{type}', tags=["EDM"], response_model=models.EDMEntityCollectionResponse)
@_edm_http_errors
def dms_api_object_list(
    db: str,
    type: str,
    page: int = 1,
    pageSize: int = 20,
    current_user: User_Model = Depends(get_current_authenticated_user)
) -> models.EDMEntityCollectionResponse:
    """
    The entities of type *type* in the database *db*, one page at a time (*page* counted from 1), in
    storage order. Each record gives the ID and the metadata of the entity, and the execution which
    created it (``meta.execution``, if any) with its end date as ``createdDate``.
    """
    
    if page < 1:
        page = 1
    if pageSize < 1:
        pageSize = 20

    _edm_check_db(db,type)
    collection = GG.db_get(db)[type]
    skip = (page - 1) * pageSize

    # 1. Fetch paginated EDM records
    records = list(
        collection.find({}, projection={"_id": 1, "meta": 1})
        .skip(skip)
        .limit(pageSize)
    )
    total_count = collection.count_documents({})

    # 2. Extract execution IDs from meta
    exec_id_keys = []
    for r in records:
        raw_id = (r.get("meta") or {}).get("execution")
        if raw_id:
            exec_id_keys.append(raw_id)
            if isinstance(raw_id, str) and ObjectId.is_valid(raw_id):
                exec_id_keys.append(ObjectId(raw_id))

    # 3. Query the MuPIF database for EndDate
    end_date_map = {}
    if exec_id_keys:
        exec_cursor = client.MuPIF.WorkflowExecutions.find(
            {"_id": {"$in": exec_id_keys}},
            projection={"_id": 1, "EndDate": 1}
        )
        for doc in exec_cursor:
            end = doc.get("EndDate")
            # stored as an ISO string (leases._localNow) or, by other writers, as a date: the record has a string
            end_date_map[str(doc["_id"])] = end.isoformat() if isinstance(end, datetime) else end

    # 4. Assemble response
    collection_items = []
    for r in records:
        meta_dict = r.get("meta") or {}
        exec_id_str = str(meta_dict.get("execution", "") or "")
        collection_items.append(
            models.EDMEntityCollectionRecord.model_validate({
                'id': str(r['_id']),
                'createdDate': end_date_map.get(exec_id_str),
                'executionId': exec_id_str,
                'meta': meta_dict,
                'dbName': db,
                'edmEntityType': type
            })
        )

    return models.EDMEntityCollectionResponse(
        collection=collection_items,
        pagination=models.Pagination_Model(
            page=page,
            pageSize=pageSize,
            totalCount=total_count
        )
    )




class GG(object):
    '''Global (static) objects for the server, used throughout. Populated at startup here below'''
    _DB={}
    _SCH={}
    _cli=client  # None

    @staticmethod
    def client_set(cli: pymongo.MongoClient):
        GG._cli=cli
    @staticmethod
    def db_get(db:str):
        if db not in GG._DB: GG._DB[db]=GG._cli[db]
        return GG._DB[db]
    @staticmethod
    def db_get_schema_object(db:str,klass:str,dbId:str):
        obj=GG.db_get(db)[klass].find_one({'_id':bson.objectid.ObjectId(dbId)})
        if obj is None: raise KeyError(f'No object {klass} with id={dbId} in the database {db}')
        assert str(obj['_id'])==dbId
        if (gridId:=obj.get('__gridfs_file__',None)):
            fs=gridfs.GridFS(GG.db_get(db))
            rawBson=fs.get(bson.objectid.ObjectId(gridId)).read()
            # RawBSONDocument implements mapping interface, could be used as a read-only dict
            # but we need to be removing things like meta and _id from the dict on the way
            # so convert it to python data
            objId=obj['_id']
            obj=bson.decode(rawBson)
            obj['_id']=objId
        return GG.schema_get_type(db,klass),obj

    @staticmethod
    def db_set_attr(db:str,klass:str,dbId:str,attr:str,rec):
        '''
        Set attribute *attr* of entity *dbId* to the database record *rec*.

        An entity stored in GridFS (a large one) is rewritten there: the document is read, changed
        and stored as a new GridFS file, the stub of the entity is pointed to it (with ``meta``
        updated as well) and the old file is removed. If the stub was changed meanwhile by another
        request, the write is refused instead of losing either change.

        :param str db: EDM database
        :param str klass: entity type
        :param str dbId: ID of the entity
        :param str attr: attribute name
        :param rec: the value, as stored in the database
        :raises KeyError: if there is no such entity
        :raises RuntimeError: if a GridFS-stored entity was changed concurrently
        '''
        coll=GG.db_get(db)[klass]
        oid=bson.objectid.ObjectId(dbId)
        stub=coll.find_one({'_id':oid},projection={'__gridfs_file__':1})
        if stub is None: raise KeyError(f'No object {klass} with id={dbId} in the database {db}')
        gridId=stub.get('__gridfs_file__',None)
        if not gridId:
            coll.update_one({'_id':oid},{'$set':{attr:rec}})
            return
        fs=gridfs.GridFS(GG.db_get(db))
        doc=bson.decode(fs.get(bson.objectid.ObjectId(gridId)).read())
        doc[attr]=rec
        newGridId=str(fs.put(bson.encode(doc)))
        upd={'__gridfs_file__':newGridId}
        if attr=='meta': upd['meta']=rec
        if coll.update_one({'_id':oid,'__gridfs_file__':gridId},{'$set':upd}).matched_count==0:
            fs.delete(bson.objectid.ObjectId(newGridId))
            raise RuntimeError(f'{db}/{klass}/{dbId} was modified concurrently; write {attr} again.')
        fs.delete(bson.objectid.ObjectId(gridId))

    @staticmethod
    def schema_get(db:str,include_id:bool=False):
        if db not in GG._SCH:
            rawSchema=GG.db_get(db)['schema'].find_one()
            if rawSchema is not None:
                if not include_id and '_id' in rawSchema: del rawSchema['_id'] # this prevents breakage when reloading
            else: raise KeyError(f'schema not found in {db=}')
            GG._SCH[db]=SchemaSchema.model_validate(rawSchema)
        return GG._SCH[db]

    @staticmethod
    def schema_get_type(db:str,type:str):
        # why do we need to access through root here? unclear
        return GG.schema_get(db).root[type]

    @staticmethod
    def schema_invalidate_cache():
        GG._SCH={}

    #@pydantic.validate_arguments
    @staticmethod
    def schema_import(db:str, json_str:str, force=False):
        schema=SchemaSchema.model_validate(json.loads(json_str))
        dms_api_schema_post(db,schema,force=force)
        GG.schema_invalidate_cache()

    #@pydantic.validate_arguments
    @staticmethod
    def schema_import_maybe(db: str, json_str:str):
        try: s=GG.schema_get(db)
        except KeyError:
             GG.schema_import(db,json_str)



def initializeEdm(client):
    GG.client_set(client)
    GG.schema_import_maybe('dms0',open(os.path.dirname(__file__)+'/dms-schema.json').read())






app.include_router(api_router, prefix="/api")
app.include_router(base_router, prefix="")
app.include_router(home_router, prefix="/home")
app.include_router(monitor_router, prefix="/mon")
app.include_router(edm_visualizer_router, prefix="/edm_visualizer")


def mount_dt_explorer(app: FastAPI, path: str) -> bool:
    """
    Serve DT Explorer, the browser tool exploring Digital Twins, under ``/dt_explorer/``: the static files of the
    directory *path* (``Explorer/`` of https://github.com/mupif/DTExplorer; its page is ``index.html``, its
    modules, styles and libraries are next to it). Its ``src/config.js`` points to ``../api/``, relative to the page:
    this API, also behind a proxy serving both under a prefix; signing in is asked by the page.

    ``/edm_visualizer/`` serves a single page (``EDM_VISUALIZER_PATH``) and cannot serve DT Explorer, which has
    several files. Nothing is mounted (``/dt_explorer/`` answers 404) if *path* has no ``index.html``.

    Returns whether it was mounted.
    """
    if not os.path.isfile(os.path.join(path, 'index.html')):
        log.info(f'DT Explorer not served: no {path}/index.html (set DT_EXPLORER_PATH).')
        return False
    # html=True: the directory URL serves index.html; StaticFiles refuses paths leaving the directory
    app.mount('/dt_explorer', StaticFiles(directory=path, html=True), name='dt_explorer')
    return True


mount_dt_explorer(app, DT_EXPLORER_PATH)



if __name__ == '__main__' and cmdline_opts.export_openapi:
    initializeEdm(pymongo.MongoClient("localhost", 27017))
    open(cmdline_opts.export_openapi,'w').write(json.dumps(app.openapi(),indent=2))


