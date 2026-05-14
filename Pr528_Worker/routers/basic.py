from fastapi import FastAPI, APIRouter, Request, Depends, status, HTTPException, Form, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import asyncio
import json
import socket
import os
import psutil
from jose import JWTError, jwt
from psycopg2 import pool
from helpers import logger, config, ph, create_and_register_token, verify_and_validate_token, delete_token_from_queue_db, delete_user_tokens_from_queue_db
from database import get_connection_pool, a_getconn, a_putconn, get_postgres_url, init_async_db, PostgreSQLDB
from models import (
    UserCreate, AdminCreate, HospitalAddRequest, HospitalRemoveRequest,
    StaffAddRequest, StaffUpdateRequest, StaffRemoveRequest, QueueAddRequest,
    QueueRemoveRequest, RoomStatusUpdateRequest, AdminRoomStatusUpdateRequest,
    StaffCompleteRequest, HospitalResponse, AdminDeleteRequest, UserLogin,
    UserResponse, Token, TokenData, TaskResponse, ReportRequest, AccountORM,
    AccountDeleteRequest, UsernameUpdateRequest, PasswordUpdateRequest,
    EmailUpdateRequest
)
from routers.admin import AdminRouter
from routers.staff import StaffRouter
from routers.user import UserRouter
import aiohttp

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="token", auto_error=False)
migration_in_progress = False


class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, List] = {}

    async def connect(self, websocket, hospital_id: int, doctor_id: int):
        await websocket.accept()
        key = f"{hospital_id}_{doctor_id}"
        if key not in self.active_connections:
            self.active_connections[key] = []
        self.active_connections[key].append(websocket)
        logger.log(f"WebSocket підключено до черги лікарні {hospital_id}, лікаря {doctor_id}", "INFO")

    def disconnect(self, websocket, hospital_id: int, doctor_id: int):
        key = f"{hospital_id}_{doctor_id}"
        if key in self.active_connections:
            self.active_connections[key].remove(websocket)
            logger.log(f"WebSocket відключено від черги лікарні {hospital_id}, лікаря {doctor_id}", "INFO")

    async def broadcast_queue_update(self, hospital_id: int, doctor_id: int, message: dict):
        key = f"{hospital_id}_{doctor_id}"
        if key in self.active_connections:
            for connection in self.active_connections[key]:
                try:
                    await connection.send_json(message)
                except:
                    pass
            logger.log(f"Оновлення черги надіслано {len(self.active_connections[key])} клієнтам", "INFO")


manager = ConnectionManager()


async def global_exception_handler(request: Request, exc: Exception):
    logger.log(f"Unhandled error at {request.url.path}: {str(exc)}", "ERROR")
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


class TEMP_FOR_TEST:
    def __init__(self, app):
        self.router = APIRouter()
        self.router.add_api_route("/test/clear-all-queues", self.clear_all_queues, methods=["POST"])
        self.router.add_api_route("/test/clear-all-tables", self.clear_all_tables, methods=["POST"])
        app.include_router(self.router)
        logger.log("TEMP_FOR_TEST ініціалізовано: додано незахищений ендпоінт /test/clear-all-tables", "INFO")

    async def clear_all_tables(self):
        logger.log("ОТРИМАНО ЗАПИТ НА ОЧИЩЕННЯ ВСІХ ТАБЛИЦЬ", "WARN")
        conn = None
        try:
            conn = await a_getconn()
            with conn.cursor() as cursor:
                cursor.execute("TRUNCATE TABLE Hospitals RESTART IDENTITY CASCADE;")
                logger.log("Таблицю Hospitals очищено", "INFO")
                cursor.execute("TRUNCATE TABLE Accounts RESTART IDENTITY CASCADE;")
                logger.log("Таблицю Accounts очищено", "INFO")
                cursor.execute("TRUNCATE TABLE salt_table RESTART IDENTITY CASCADE;")
                logger.log("Таблицю salt_table очищено", "INFO")
                cursor.execute("TRUNCATE TABLE patients RESTART IDENTITY CASCADE;")
                logger.log("Таблицю patients очищено", "INFO")
                conn.commit()
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.post(f"http://{queue_db_host}:{queue_db_port}/queue-db/admin/clear-all", timeout=5) as resp:
                    if resp.status != 200:
                        logger.log(f"Помилка очищення queue-db: {await resp.text()}", "WARN")
            logger.log("ВСІ ТАБЛИЦІ УСПІШНО ОЧИЩЕНО", "WARN")
            return {"message": "All tables cleared successfully"}
        except Exception as e:
            if conn:
                conn.rollback()
            logger.log(f"Помилка при очищенні таблиць: {str(e)}", "ERROR")
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error clearing tables: {str(e)}")
        finally:
            await a_putconn(conn)

    async def clear_all_queues(self):
        logger.log("Отримано запит на очищення всіх черг (SQLite через queue-db)", "WARN")
        queue_db_host = config.get('QUEUE_DB_HOST')
        queue_db_port = config.get('QUEUE_DB_PORT')
        async with aiohttp.ClientSession() as session:
            async with session.post(f"http://{queue_db_host}:{queue_db_port}/queue-db/admin/clear-all-queues", timeout=5) as resp:
                if resp.status == 200:
                    return await resp.json()
                else:
                    error_text = await resp.text()
                    logger.log(f"Помилка очищення черг через queue-db: {error_text}", "ERROR")
                    raise HTTPException(status_code=resp.status, detail=error_text)


async def get_current_user_optional(token: str = Depends(oauth2_scheme)):
    if not token:
        return None
    try:
        return await get_current_user(token)
    except HTTPException:
        return None


async def get_current_user(token: str = Depends(oauth2_scheme)):
    credentials_exception = HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Could not validate credentials", headers={"WWW-Authenticate": "Bearer"})
    if token is None:
        raise credentials_exception
    payload = await verify_and_validate_token(token)
    if not payload:
        raise credentials_exception
    email = payload.get("sub")
    role = payload.get("role")
    if email is None or role is None:
        raise credentials_exception
    conn = None
    try:
        conn = await a_getconn()
        with conn.cursor() as cursor:
            cursor.execute("SELECT id, username, email, password_hash, role, hospital_id, position, hired_at, fired_at, created_at FROM Accounts WHERE email = %s", (email,))
            user = cursor.fetchone()
            if user is None or user[4] != role:
                raise credentials_exception
            return {
                "id": user[0], "username": user[1], "email": user[2], "hashed_password": user[3],
                "role": user[4], "hospital_id": user[5], "position": user[6],
                "hired_at": user[7], "fired_at": user[8], "created_at": user[9]
            }
    finally:
        await a_putconn(conn)


async def get_current_admin(token: str = Depends(oauth2_scheme)):
    user = await get_current_user(token)
    if user["role"] != "admin":
        logger.log(f"Спроба доступу до адмін ендпоінту користувачем з роллю: {user['role']}", "WARN")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Admin access required")
    return user


async def get_current_staff(token: str = Depends(oauth2_scheme)):
    user = await get_current_user(token)
    if user["role"] != "staff":
        logger.log(f"Спроба доступу до staff ендпоінту користувачем з роллю: {user['role']}", "WARN")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Staff access required")
    if user["fired_at"] is not None:
        logger.log(f"Звільнений співробітник {user['username']} намагається отримати доступ", "WARN")
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account is deactivated")
    return user


async def get_current_user_without_role_check(token: str = Depends(oauth2_scheme)):
    credentials_exception = HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Could not validate credentials", headers={"WWW-Authenticate": "Bearer"})
    try:
        payload = jwt.decode(token, config.get('SECRET_KEY'), algorithms=[config.get('ALGORITHM')])
        email: str = payload.get("sub")
        if email is None:
            raise credentials_exception
        token_data = TokenData(email=email)
    except JWTError:
        raise credentials_exception
    conn = None
    try:
        conn = await a_getconn()
        with conn.cursor() as cursor:
            cursor.execute("SELECT id, username, email, password_hash, role, hospital_id, position, hired_at, fired_at, created_at FROM Accounts WHERE email = %s", (token_data.email,))
            user = cursor.fetchone()
            if user is None:
                logger.log(f"Користувача з email {token_data.email} не знайдено в БД", "WARN")
                raise credentials_exception
            return {
                "id": user[0], "username": user[1], "email": user[2], "hashed_password": user[3],
                "role": user[4], "hospital_id": user[5], "position": user[6],
                "hired_at": user[7], "fired_at": user[8], "created_at": user[9]
            }
    finally:
        await a_putconn(conn)


class PublicRouter:
    def __init__(self, app):
        self.app = app
        self.router = APIRouter(tags=["public"])

        @self.router.get("/")
        def welcome_page(request: Request):
            return {"detail": "stub"}

        @self.router.get("/login")
        def login_page(request: Request):
            return {"detail": "stub"}

        @self.router.get("/register")
        def register_page(request: Request):
            return {"detail": "stub"}

        @self.router.post("/register")
        async def register(request: Request, username: str = Form(...), email: str = Form(...), password: str = Form(...)):
            logger.log(f"Спроба реєстрації користувача з username: {username}, email: {email}", "INFO")
            if not username.isalnum():
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Username must be alphanumeric")
            if '@' not in email or '.' not in email:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid email format")
            if len(password) < 6:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Password must be at least 6 characters")
            hashed_pw = await asyncio.to_thread(ph.hash, password)
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT email, username FROM Accounts WHERE email = %s OR username = %s", (email, username))
                    if cursor.fetchone():
                        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Email or username already registered")
                    cursor.execute("INSERT INTO Accounts (username, email, password_hash, role, created_at) VALUES (%s, %s, %s, %s, %s) RETURNING id",
                                   (username, email, hashed_pw, 'user', datetime.utcnow().isoformat()))
                    conn.commit()
                logger.log(f"Користувач успішно зареєстрований: {username}", "INFO")
                return {"message": "User registered successfully", "username": username, "email": email}
            finally:
                await a_putconn(conn)

        @self.router.post("/token", response_model=Token)
        async def login(form_data: OAuth2PasswordRequestForm = Depends()):
            logger.log(f"Спроба входу з логіном: {form_data.username}", "INFO")
            conn, user = None, None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT username, email, password_hash, role, fired_at FROM Accounts WHERE email = %s OR username = %s",
                                   (form_data.username, form_data.username))
                    user = cursor.fetchone()
            finally:
                await a_putconn(conn)
            if not user:
                logger.log(f"Невдала спроба входу (користувача не знайдено): {form_data.username}", "ERROR")
                raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Incorrect login or password", headers={"WWW-Authenticate": "Bearer"})
            if not await asyncio.to_thread(ph.verify, user[2], form_data.password):
                logger.log(f"Невдала спроба входу (невірний пароль): {form_data.username}", "ERROR")
                raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Incorrect login or password", headers={"WWW-Authenticate": "Bearer"})
            if user[3] == 'staff' and user[4] is not None:
                logger.log(f"Спроба входу звільненого співробітника: {user[0]}", "WARN")
                raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account is deactivated")
            logger.log(f"Успішний вхід користувача: {user[0]} з роллю {user[3]}", "INFO")
            token = await create_and_register_token(user[1], user[3])
            return {"access_token": token, "token_type": "bearer"}

        @self.router.get("/maintenance")
        def maintenance_page(request: Request):
            return {"detail": "stub"}

        @self.router.post("/logout")
        async def logout(current_user: dict = Depends(get_current_user), token: str = Depends(oauth2_scheme)):
            try:
                payload = jwt.decode(token, config.get('SECRET_KEY'), algorithms=[config.get('ALGORITHM')])
                jti = payload.get("jti")
                if jti:
                    await delete_token_from_queue_db(jti)
            except Exception:
                pass
            return {"message": "Successfully logged out"}


async def lifespan(app):
    global migration_in_progress
    logger.log("Ініціалізація пулу з'єднань з PostgreSQL", "INFO")
    pool_instance = get_connection_pool()
    conn = pool_instance.getconn()
    tables_exist = False
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT 1 FROM information_schema.tables WHERE table_name = 'accounts'")
        tables_exist = cursor.fetchone() is not None
        cursor.close()
        if not tables_exist:
            logger.log("База даних порожня. Виконується початкове створення таблиць...", "INFO")
            PostgreSQLDB(conn).setup_tables()
    finally:
        pool_instance.putconn(conn)
    if tables_exist:
        logger.log("База даних вже ініціалізована. Перевірка структури через міграції...", "INFO")
        logger.log("Міграції пропущено (функція check_and_run_migrations відсутня)", "WARN")
    logger.log("Ініціалізація асинхронного двигуна БД", "INFO")
    await init_async_db()
    logger.log(f"Використовується статичний адмін код: 111", "INFO")
    yield
    logger.log("Закриття пулу з'єднань з PostgreSQL", "INFO")
    if pool_instance:
        pool_instance.closeall()


def create_app():
    app = FastAPI(lifespan=lifespan)
    app.add_exception_handler(Exception, global_exception_handler)
    test_cleaner = TEMP_FOR_TEST(app)

    pool_instance = get_connection_pool()
    admin_router = AdminRouter(app, get_current_admin, pool_instance)
    staff_router = StaffRouter(app, get_current_staff, pool_instance, manager)
    user_router = UserRouter(app, get_current_user, get_current_user_without_role_check, pool_instance, manager)
    public_router = PublicRouter(app)

    app.include_router(admin_router.router)
    app.include_router(staff_router.router)
    app.include_router(user_router.router)
    app.include_router(public_router.router)

    @app.websocket("/ws/queue/{hospital_id}/{doctor_id}")
    async def websocket_queue_endpoint(websocket, hospital_id: int, doctor_id: int):
        await manager.connect(websocket, hospital_id, doctor_id)
        try:
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            manager.disconnect(websocket, hospital_id, doctor_id)

    @app.get("/home")
    async def home_page(request: Request, current_user: dict = Depends(get_current_user_optional)):
        logger.log("Запит домашньої сторінки", "INFO")
        if not current_user:
            return RedirectResponse(url="/login")
        role = current_user["role"]
        if role == "admin":
            logger.log(f"Редирект адміністратора {current_user['username']} на admin_home", "INFO")
            return RedirectResponse(url="/admin/home")
        elif role == "staff":
            logger.log(f"Редирект співробітника {current_user['username']} на staff_home", "INFO")
            return RedirectResponse(url="/staff/home")
        else:
            logger.log(f"Редирект користувача {current_user['username']} на user_home", "INFO")
            return RedirectResponse(url="/user/home")

    @app.get("/healthcheck")
    async def healthcheck():
        cpu_load = psutil.cpu_percent(interval=0.1)
        ram_load = psutil.virtual_memory().percent
        gpu_load = 0
        return {
            "Type": "worker",
            "cpu": f"{int(cpu_load):03d}",
            "ram": f"{int(ram_load):03d}",
            "gpu": f"{int(gpu_load):03d}"
        }

    @app.post("/admin/run-migration")
    async def admin_run_migration(request: Request, admin=Depends(get_current_admin)):
        global migration_in_progress
        logger.log("Адміністратор запустив міграцію", "INFO")
        migration_in_progress = True
        try:
            from alembic.config import Config
            from alembic import command
            url = get_postgres_url(async_driver=False)
            al_cfg = Config("alembic.ini")
            al_cfg.set_main_option("sqlalchemy.url", url)
            command.upgrade(al_cfg, "head")
            return {"message": "Migration completed"}
        finally:
            migration_in_progress = False

    return app