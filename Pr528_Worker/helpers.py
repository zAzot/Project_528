import os
import subprocess
import time
import shutil
import secrets
import hashlib
import uuid
from datetime import datetime, timedelta
from argon2 import PasswordHasher
from jose import jwt
from typing import Optional, List
import asyncio
import logging
import socket
import aiohttp
import sys
from ipaddress import ip_network
from logging.handlers import RotatingFileHandler

class ConfigReader:
    _instance = None
    _config = {}
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._load_config()
        return cls._instance
    def _load_config(self):
        from dotenv import load_dotenv
        load_dotenv()
        secret = os.getenv('SECRET_KEY')
        if not secret:
            raise ValueError("[ERROR] SECRET_KEY not found in .env file. System cannot start for security reasons.")
        self._config = {
            'SECRET_KEY': secret,
            'ALGORITHM': os.getenv('ALGORITHM', 'HS256'),
            'ACCESS_TOKEN_EXPIRE_MINUTES': int(os.getenv('ACCESS_TOKEN_EXPIRE_MINUTES', '30')),
            'ADMIN_STATIC_CODE': os.getenv('ADMIN_STATIC_CODE', '111'),
            'POSTGRES_HOST': os.getenv('POSTGRES_HOST', 'localhost'),
            'POSTGRES_DATABASE': os.getenv('POSTGRES_DATABASE', 'postgres'),
            'POSTGRES_USER': os.getenv('POSTGRES_USER', 'postgres'),
            'POSTGRES_PASSWORD': os.getenv('POSTGRES_PASSWORD', 'mysecretpassword'),
            'POSTGRES_PORT': int(os.getenv('POSTGRES_PORT', '8002')),
            'QUEUE_DB_HOST': os.getenv('QUEUE_DB_HOST', 'localhost'),
            'QUEUE_DB_PORT': int(os.getenv('QUEUE_DB_PORT', '8003')),
            'BROKER_HOST': os.getenv('BROKER_HOST', 'localhost'),
            'TOKEN_TTL_SECONDS': int(os.getenv('TOKEN_TTL_SECONDS', '3600')),
            'CONTAINER_NAME_POSTGRES': os.getenv('CONTAINER_NAME_POSTGRES', 'test-postgres'),
            'DOCKER_DESKTOP_PATH': os.getenv('DOCKER_DESKTOP_PATH', r"C:\Program Files\Docker\Docker\Docker Desktop.exe")
        }
    def get(self, key, default=None):
        return self._config.get(key, default)
    def set(self, key, value):
        self._config[key] = value

config = ConfigReader()

SECRET_KEY = config.get('SECRET_KEY')
ALGORITHM = config.get('ALGORITHM')
ACCESS_TOKEN_EXPIRE_MINUTES = config.get('ACCESS_TOKEN_EXPIRE_MINUTES')
ADMIN_STATIC_CODE = config.get('ADMIN_STATIC_CODE')
ph = PasswordHasher()

class LogCapture:
    _instance = None
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            logs_dir = "logs"
            if not os.path.exists(logs_dir): os.makedirs(logs_dir)
            cls._instance.logger = logging.getLogger("project_527")
            cls._instance.logger.setLevel(logging.INFO)
            import multiprocessing
            if multiprocessing.current_process().name == 'MainProcess':
                try:
                    handler = RotatingFileHandler('logs/app.log', maxBytes=10*1024*1024, backupCount=5, encoding='utf-8')
                    cls._instance.logger.addHandler(handler)
                except Exception: pass
        return cls._instance
    def log(self, message, level="INFO"):
        prefix_map = {"INFO": "[INFO]   ", "ERROR": "[ERROR]  ", "REQW": "[REQW]   ", "WARN": "[WARN]   "}
        prefix = prefix_map.get(level, f"[{level}]  ")
        formatted = f"{prefix}{message}"
        print(formatted)
        if level == "ERROR": self.logger.error(formatted)
        elif level == "WARN": self.logger.warning(formatted)
        else: self.logger.info(formatted)

logger = LogCapture()

def create_access_token(data: dict, expires_delta: Optional[timedelta] = None):
    to_encode = data.copy()
    if expires_delta:
        expire = datetime.utcnow() + expires_delta
    else:
        expire = datetime.utcnow() + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    jti = str(uuid.uuid4())
    to_encode.update({"exp": expire, "jti": jti})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt, jti

async def register_token_in_queue_db(jti: str, sub: str, token: str):
    queue_db_host = config.get('QUEUE_DB_HOST')
    queue_db_port = config.get('QUEUE_DB_PORT')
    try:
        async with aiohttp.ClientSession() as session:
            payload = {"jti": jti, "sub": sub, "token": token}
            async with session.post(f"http://{queue_db_host}:{queue_db_port}/queue-db/token/add", json=payload, timeout=5) as resp:
                if resp.status != 200:
                    logger.log(f"Помилка реєстрації токена в queue-db: {await resp.text()}", "WARN")
    except Exception as e:
        logger.log(f"Не вдалося зареєструвати токен в queue-db: {e}", "WARN")

async def validate_token_with_queue_db(jti: str) -> Optional[dict]:
    queue_db_host = config.get('QUEUE_DB_HOST')
    queue_db_port = config.get('QUEUE_DB_PORT')
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/token/{jti}", timeout=5) as resp:
                if resp.status == 200:
                    return await resp.json()
    except Exception as e:
        logger.log(f"Помилка валідації токена в queue-db: {e}", "WARN")
    return None

async def delete_token_from_queue_db(jti: str):
    queue_db_host = config.get('QUEUE_DB_HOST')
    queue_db_port = config.get('QUEUE_DB_PORT')
    try:
        async with aiohttp.ClientSession() as session:
            async with session.delete(f"http://{queue_db_host}:{queue_db_port}/queue-db/token/{jti}", timeout=5) as resp:
                if resp.status != 200:
                    logger.log(f"Помилка видалення токена з queue-db: {resp.status}", "WARN")
    except Exception as e:
        logger.log(f"Не вдалося видалити токен з queue-db: {e}", "WARN")

async def delete_user_tokens_from_queue_db(sub: str):
    queue_db_host = config.get('QUEUE_DB_HOST')
    queue_db_port = config.get('QUEUE_DB_PORT')
    try:
        async with aiohttp.ClientSession() as session:
            async with session.delete(f"http://{queue_db_host}:{queue_db_port}/queue-db/token/user/{sub}", timeout=5) as resp:
                if resp.status != 200:
                    logger.log(f"Помилка видалення токенів користувача з queue-db: {resp.status}", "WARN")
    except Exception as e:
        logger.log(f"Не вдалося видалити токени користувача з queue-db: {e}", "WARN")

async def create_and_register_token(sub: str, role: str, expires_delta: Optional[timedelta] = None):
    token, jti = create_access_token({"sub": sub, "role": role}, expires_delta)
    await register_token_in_queue_db(jti, sub, token)
    return token

async def verify_and_validate_token(token: str, required_role: Optional[str] = None) -> Optional[dict]:
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        jti = payload.get("jti")
        if not jti:
            return None
        token_record = await validate_token_with_queue_db(jti)
        if not token_record or token_record.get("token") != token:
            return None
        if required_role and payload.get("role") != required_role:
            return None
        return payload
    except jwt.JWTError:
        return None

def verify_password(plain_password: str, hashed_password: str) -> bool:
    try: return ph.verify(hashed_password, plain_password)
    except Exception: return False

async def verify_password_async(plain_password: str, hashed_password: str) -> bool:
    return await asyncio.to_thread(ph.verify, hashed_password, plain_password)

async def hash_password_async(password: str) -> str:
    return await asyncio.to_thread(ph.hash, password)

def ensure_container_running(container_name, image_name, ports, env_vars=None):
    logger.log(f"Перевірка статусу контейнера {container_name}", "INFO")
    docker_path = shutil.which("docker")
    if not docker_path:
        logger.log("Помилка: Docker не знайдено. Переконайтеся, що він встановлений та доданий до PATH.", "ERROR")
        return False
    check_process = subprocess.Popen([docker_path, "ps", "-a", "--filter", f"name={container_name}", "--format", "{{.Names}}"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='strict')
    stdout, stderr = check_process.communicate()
    if container_name not in stdout:
        logger.log(f"Контейнер {container_name} не знайдено, створюємо новий", "INFO")
        cmd = [docker_path, "run", "--name", container_name]
        if env_vars:
            for k, v in env_vars.items(): cmd.extend(["-e", f"{k}={v}"])
        cmd.extend(["-d"] + ports.split() + [image_name])
        create_process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='strict')
        stdout, stderr = create_process.communicate()
        if create_process.returncode != 0: return False
        logger.log(f"Контейнер {container_name} створено та запущено", "INFO")
    else:
        running_process = subprocess.Popen([docker_path, "ps", "--filter", f"name={container_name}", "--filter", "status=running", "--format", "{{.Names}}"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='strict')
        stdout, stderr = running_process.communicate()
        if container_name in stdout: logger.log(f"Контейнер {container_name} вже запущений", "INFO")
        else:
            start_process = subprocess.Popen([docker_path, "start", container_name], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='strict')
            stdout, stderr = start_process.communicate()
            if start_process.returncode != 0: return False
    return True

async def wait_for_services():
    main_db_found = False
    queue_db_found = False
    broker_found = False
    while not (main_db_found and queue_db_found and broker_found):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(('8.8.8.8', 80))
            local_ip = s.getsockname()[0]
        except Exception:
            local_ip = '127.0.0.1'
        finally:
            s.close()
        subnet = '.'.join(local_ip.split('.')[:-1]) + '.0/24'
        network = ip_network(subnet, strict=False)
        logger.log(f"Сканування підмережі: {subnet} (локальний IP: {local_ip})", "INFO")
        tasks = []
        async def check_local():
            nonlocal main_db_found, queue_db_found, broker_found
            for port, expected_type, config_key in [(8002, "main-db", 'POSTGRES_HOST'), (8003, "queue-db", 'QUEUE_DB_HOST'), (8000, "broker", 'BROKER_HOST')]:
                if (expected_type == "main-db" and main_db_found) or (expected_type == "queue-db" and queue_db_found) or (expected_type == "broker" and broker_found):
                    continue
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.get(f"http://127.0.0.1:{port}/healthcheck", timeout=0.5) as resp:
                            if resp.status == 200:
                                data = await resp.json()
                                if data.get("Type") == expected_type:
                                    logger.log(f"Знайдено {expected_type} на 127.0.0.1:{port}", "INFO")
                                    config.set(config_key, "127.0.0.1")
                                    if expected_type == "main-db":
                                        main_db_found = True
                                    elif expected_type == "queue-db":
                                        queue_db_found = True
                                    elif expected_type == "broker":
                                        broker_found = True
                except Exception:
                    pass
        async def check_node(ip):
            nonlocal main_db_found, queue_db_found, broker_found
            for port, expected_type, config_key in [(8002, "main-db", 'POSTGRES_HOST'), (8003, "queue-db", 'QUEUE_DB_HOST'), (8000, "broker", 'BROKER_HOST')]:
                if (expected_type == "main-db" and main_db_found) or (expected_type == "queue-db" and queue_db_found) or (expected_type == "broker" and broker_found):
                    continue
                url = f"http://{ip}:{port}/healthcheck"
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.get(url, timeout=0.5) as resp:
                            if resp.status == 200:
                                data = await resp.json()
                                if data.get("Type") == expected_type:
                                    logger.log(f"Знайдено {expected_type} на {ip}:{port}", "INFO")
                                    config.set(config_key, ip)
                                    if expected_type == "main-db":
                                        main_db_found = True
                                    elif expected_type == "queue-db":
                                        queue_db_found = True
                                    elif expected_type == "broker":
                                        broker_found = True
                except Exception:
                    pass
        tasks.append(check_local())
        for ip in network.hosts():
            if str(ip) == local_ip:
                continue
            tasks.append(check_node(str(ip)))
        await asyncio.gather(*tasks)
        if not (main_db_found and queue_db_found and broker_found):
            logger.log(f"Очікування появи сервісів... main-db: {main_db_found}, queue-db: {queue_db_found}, broker: {broker_found}", "WARN")
            await asyncio.sleep(5)
    logger.log("Всі необхідні сервіси знайдено", "INFO")