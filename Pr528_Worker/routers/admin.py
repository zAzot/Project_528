from fastapi import APIRouter, HTTPException, status, Form, Depends, Request
from datetime import datetime
import asyncio
import json
import os
import socket
import time
import gc
import hashlib
from models import AdminCreate, HospitalAddRequest, HospitalRemoveRequest, StaffAddRequest, StaffUpdateRequest, StaffRemoveRequest, AdminRoomStatusUpdateRequest, AdminDeleteRequest, HospitalResponse, UserResponse
from helpers import logger, ph, ADMIN_STATIC_CODE, config
from typing import List, Optional
from database import a_getconn, a_putconn
import aiohttp

class AdminRouter:
    def __init__(self, app, get_current_admin, connection_pool):
        self.app = app
        self.get_current_admin = get_current_admin
        self.connection_pool = connection_pool
        self.router = APIRouter(prefix="/admin", tags=["admin"])
        @self.router.get("/home")
        async def admin_home_page(request: Request, current_admin: dict = Depends(self.get_current_admin)):
            return {"message": "stub"}
        @self.router.get("/me", response_model=UserResponse)
        async def get_admin_profile(current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Запит профілю адміністратора: {current_admin['username']}", "INFO")
            return current_admin
        @self.router.get("/logs")
        async def get_server_logs(server_name: Optional[str] = None, current_admin: dict = Depends(self.get_current_admin)):
            host = socket.gethostname()
            if server_name and server_name != host:
                logger.log(f"Логи для сервера {server_name} не знайдено", "WARN")
                raise HTTPException(status_code=404, detail=f"Server {server_name} not found")
            logger.log(f"Адміністратор {current_admin['username']} отримав повний лог сервера {host}", "INFO")
            if not os.path.exists("logs/app.log"): return {"server": host, "content": ""}
            with open("logs/app.log", "r", encoding="utf-8") as f: return {"server": host, "content": f.read()}
        @self.router.post("/db/manage")
        async def db_manage(query: str = Form(...), current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Спроба виконання прямого SQL запиту відхилена: {current_admin['username']}", "ERROR")
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Direct SQL execution is disabled for security reasons.")
        @self.router.post("/register")
        async def admin_register(admin_data: AdminCreate = Form(...)):
            logger.log(f"Спроба реєстрації адміністратора з username: {admin_data.username}, email: {admin_data.email}", "INFO")
            provided_hash = hashlib.sha256(admin_data.admin_code.encode()).hexdigest()
            static_code_hash = hashlib.sha256(ADMIN_STATIC_CODE.encode()).hexdigest()
            if provided_hash != static_code_hash:
                logger.log(f"Неправильний адмін-код при реєстрації адміністратора", "ERROR")
                raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid admin code")
            hashed_pw = await asyncio.to_thread(ph.hash, admin_data.password)
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT email, username FROM Accounts WHERE email = %s OR username = %s", (admin_data.email, admin_data.username))
                    if cursor.fetchone():
                        logger.log(f"Адміністратор з таким email або username вже існує", "ERROR")
                        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Email or username already registered")
                    cursor.execute("INSERT INTO Accounts (username, email, password_hash, role, created_at) VALUES (%s, %s, %s, %s, %s) RETURNING id", (admin_data.username, admin_data.email, hashed_pw, 'admin', datetime.utcnow().isoformat()))
                    conn.commit()
                    logger.log(f"Адміністратор успішно зареєстрований: {admin_data.username}", "INFO")
                    return {"message": "Admin registered successfully", "username": admin_data.username, "email": admin_data.email}
            finally:
                await a_putconn(conn)
        @self.router.post("/delete")
        async def admin_delete(delete_data: AdminDeleteRequest, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Спроба видалення адміністратором акаунта: {delete_data.email}", "INFO")
            p_hash = hashlib.sha256(delete_data.admin_code.encode()).hexdigest()
            s_hash = hashlib.sha256(ADMIN_STATIC_CODE.encode()).hexdigest()
            if p_hash != s_hash:
                logger.log(f"Неправильний адмін-код при видаленні акаунта", "ERROR")
                raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid admin code")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT role FROM Accounts WHERE email = %s", (delete_data.email,))
                    user = cursor.fetchone()
                    if not user:
                        logger.log(f"Акаунт з email {delete_data.email} не знайдено", "ERROR")
                        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found")
                    if user[0] == 'admin':
                        logger.log(f"Спроба видалення адміністратора: {delete_data.email}", "WARN")
                        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot delete admin accounts")
                    cursor.execute("DELETE FROM Accounts WHERE email = %s", (delete_data.email,))
                    conn.commit()
                    logger.log(f"Акаунт {delete_data.email} успішно видалено адміністратором", "INFO")
                    return {"message": f"Account {delete_data.email} deleted successfully"}
            finally:
                await a_putconn(conn)
        @self.router.post("/hospitals/add")
        async def add_hospital(hospital_data: HospitalAddRequest, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} додає нову лікарню: {hospital_data.name}", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT id FROM Hospitals WHERE name = %s", (hospital_data.name,))
                    if cursor.fetchone():
                        logger.log(f"Лікарня з назвою {hospital_data.name} вже існує", "ERROR")
                        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Hospital with this name already exists")
                    metadata_json = json.dumps(hospital_data.metadata) if hospital_data.metadata else '{}'
                    cursor.execute("INSERT INTO Hospitals (name, address, metadata) VALUES (%s, %s, %s) RETURNING id", (hospital_data.name, hospital_data.address, metadata_json))
                    hospital_id = cursor.fetchone()[0]
                    cursor.execute("SELECT id FROM Accounts WHERE role = 'staff' AND hospital_id IS NULL")
                    doctors = [row[0] for row in cursor.fetchall()]
                    queue_db_host = config.get('QUEUE_DB_HOST')
                    queue_db_port = config.get('QUEUE_DB_PORT')
                    async with aiohttp.ClientSession() as session:
                        payload = {"hospital_id": hospital_id, "hospital_name": hospital_data.name, "doctors": doctors}
                        async with session.post(f"http://{queue_db_host}:{queue_db_port}/queue-db/hospitals/create", json=payload, timeout=5) as resp:
                            if resp.status != 200:
                                logger.log(f"Помилка створення SQLite бази в queue-db: {await resp.text()}", "ERROR")
                                raise HTTPException(status_code=500, detail="Failed to create queue database")
                    conn.commit()
                    logger.log(f"Лікарню {hospital_data.name} (ID: {hospital_id}) успішно додано", "INFO")
                    return {"message": "Hospital added successfully", "hospital_id": hospital_id}
            except Exception as e:
                if conn: conn.rollback()
                logger.log(f"Помилка додавання лікарні: {str(e)}", "ERROR")
                raise HTTPException(status_code=500, detail=str(e))
            finally:
                await a_putconn(conn)
        @self.router.delete("/hospitals/remove")
        async def remove_hospital(remove_data: HospitalRemoveRequest, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} видаляє лікарню ID: {remove_data.hospital_id}", "WARN")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT name FROM Hospitals WHERE id = %s", (remove_data.hospital_id,))
                    hospital = cursor.fetchone()
                    if not hospital:
                        logger.log(f"Лікарню з ID {remove_data.hospital_id} не знайдено", "ERROR")
                        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Hospital not found")
                    hospital_name = hospital[0]
                    cursor.execute("UPDATE Accounts SET hospital_id = NULL, position = NULL, hired_at = NULL, fired_at = NULL WHERE hospital_id = %s", (remove_data.hospital_id,))
                    cursor.execute("DELETE FROM Hospitals WHERE id = %s", (remove_data.hospital_id,))
                    queue_db_host = config.get('QUEUE_DB_HOST')
                    queue_db_port = config.get('QUEUE_DB_PORT')
                    async with aiohttp.ClientSession() as session:
                        async with session.delete(f"http://{queue_db_host}:{queue_db_port}/queue-db/hospitals/remove", json={"hospital_id": remove_data.hospital_id}, timeout=5) as resp:
                            if resp.status != 200:
                                logger.log(f"Помилка видалення SQLite бази в queue-db: {await resp.text()}", "ERROR")
                    conn.commit()
                    logger.log(f"Лікарню {hospital_name} (ID: {remove_data.hospital_id}) успішно видалено", "INFO")
                    return {"message": f"Hospital {hospital_name} removed successfully"}
            except Exception as e:
                if conn: conn.rollback()
                logger.log(f"Помилка видалення лікарні: {str(e)}", "ERROR")
                raise HTTPException(status_code=500, detail=str(e))
            finally:
                await a_putconn(conn)
        @self.router.get("/hospitals/list", response_model=List[HospitalResponse])
        async def list_hospitals(current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} запитує список лікарень", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT id, name, address, metadata FROM Hospitals ORDER BY name")
                    hospitals = cursor.fetchall()
                    result = [{"id": h[0], "name": h[1], "address": h[2], "metadata": h[3] if h[3] else {}} for h in hospitals]
                    logger.log(f"Знайдено {len(result)} лікарень", "INFO")
                    return result
            except Exception as e:
                logger.log(f"Помилка отримання списку лікарень: {str(e)}", "ERROR")
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error listing hospitals: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.post("/staff/add")
        async def add_staff(staff_data: StaffAddRequest, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} додає нового співробітника {staff_data.username} до лікарні ID: {staff_data.hospital_id}", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT id FROM Hospitals WHERE id = %s", (staff_data.hospital_id,))
                    if not cursor.fetchone():
                        logger.log(f"Лікарню з ID {staff_data.hospital_id} не знайдено", "ERROR")
                        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Hospital not found")
                    hashed_pw = await asyncio.to_thread(ph.hash, staff_data.password)
                    cursor.execute("SELECT id, role, username FROM Accounts WHERE email = %s OR username = %s", (staff_data.email, staff_data.username))
                    existing_user = cursor.fetchone()
                    created_at = datetime.utcnow().isoformat()
                    if existing_user:
                        staff_id, role, username = existing_user
                        if role == 'admin':
                            logger.log(f"Спроба призначити адміністратора {username} персоналом", "WARN")
                            raise HTTPException(status_code=400, detail="Cannot assign admin as staff")
                        logger.log(f"Оновлення існуючого користувача {username} до ролі персоналу", "INFO")
                        cursor.execute("UPDATE Accounts SET role = 'staff', hospital_id = %s, position = %s, hired_at = %s, fired_at = NULL WHERE id = %s", (staff_data.hospital_id, staff_data.position, created_at, staff_id))
                    else:
                        hired_at = created_at
                        cursor.execute("INSERT INTO Accounts (username, email, password_hash, role, hospital_id, position, hired_at, created_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id", (staff_data.username, staff_data.email, hashed_pw, 'staff', staff_data.hospital_id, staff_data.position, hired_at, created_at))
                        staff_id = cursor.fetchone()[0]
                        username = staff_data.username
                    queue_db_host = config.get('QUEUE_DB_HOST')
                    queue_db_port = config.get('QUEUE_DB_PORT')
                    async with aiohttp.ClientSession() as session:
                        payload = {"hospital_id": staff_data.hospital_id, "doctor_id": staff_id}
                        async with session.post(f"http://{queue_db_host}:{queue_db_port}/queue-db/doctor/add", json=payload, timeout=5) as resp:
                            if resp.status != 200:
                                logger.log(f"Помилка додавання лікаря в queue-db: {await resp.text()}", "WARN")
                    conn.commit()
                    logger.log(f"Співробітника {username} додано/оновлено в лікарні ID {staff_data.hospital_id} (ID: {staff_id})", "INFO")
                    return {"message": "Staff added successfully", "staff_id": staff_id}
            except HTTPException:
                if conn: conn.rollback()
                raise
            except Exception as e:
                if conn: conn.rollback()
                logger.log(f"Помилка додавання співробітника: {str(e)}", "ERROR")
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error adding staff: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.get("/staff/list")
        async def list_all_staff(current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} запитує список всього персоналу", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                cursor = conn.cursor()
                cursor.execute("SELECT a.id, a.username, a.email, a.role, a.hospital_id, a.position, a.hired_at, a.fired_at, a.created_at, h.name as hospital_name FROM Accounts a LEFT JOIN Hospitals h ON a.hospital_id = h.id WHERE a.role = 'staff' ORDER BY a.username")
                staff_list = cursor.fetchall()
                cursor.close()
                result = [{"id": s[0], "username": s[1], "email": s[2], "role": s[3], "hospital_id": s[4], "position": s[5], "hired_at": s[6], "fired_at": s[7], "created_at": s[8]} for s in staff_list]
                logger.log(f"Знайдено {len(result)} записів персоналу", "INFO")
                return result
            except Exception as e:
                logger.log(f"Помилка отримання списку персоналу: {str(e)}", "ERROR")
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error listing staff: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.get("/staff/{staff_id}")
        async def get_staff(staff_id: int, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} запитує дані співробітника ID: {staff_id}", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                cursor = conn.cursor()
                cursor.execute("SELECT id, username, email, role, hospital_id, position, hired_at, fired_at, created_at FROM Accounts WHERE id = %s AND role = 'staff'", (staff_id,))
                staff = cursor.fetchone()
                cursor.close()
                if not staff:
                    logger.log(f"Співробітника з ID {staff_id} не знайдено", "ERROR")
                    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Staff member not found")
                return {"id": staff[0], "username": staff[1], "email": staff[2], "role": staff[3], "hospital_id": staff[4], "position": staff[5], "hired_at": staff[6], "fired_at": staff[7], "created_at": staff[8]}
            finally:
                await a_putconn(conn)
        @self.router.put("/staff/{staff_id}")
        async def update_staff(staff_id: int, update_data: StaffUpdateRequest, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} оновлює дані співробітника ID: {staff_id}", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                cursor = conn.cursor()
                cursor.execute("SELECT id FROM Accounts WHERE id = %s AND role = 'staff'", (staff_id,))
                if not cursor.fetchone():
                    cursor.close()
                    logger.log(f"Співробітника з ID {staff_id} не знайдено", "ERROR")
                    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Staff member not found")
                update_fields, params = [], []
                if update_data.hospital_id is not None:
                    cursor.execute("SELECT id FROM Hospitals WHERE id = %s", (update_data.hospital_id,))
                    if not cursor.fetchone():
                        cursor.close()
                        logger.log(f"Лікарню з ID {update_data.hospital_id} не знайдено", "ERROR")
                        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Hospital not found")
                    update_fields.append("hospital_id = %s")
                    params.append(update_data.hospital_id)
                if update_data.position is not None:
                    update_fields.append("position = %s")
                    params.append(update_data.position)
                if update_data.fired_at is not None:
                    update_fields.append("fired_at = %s")
                    params.append(update_data.fired_at)
                if update_fields:
                    params.append(staff_id)
                    cursor.execute(f"UPDATE Accounts SET {', '.join(update_fields)} WHERE id = %s", params)
                conn.commit()
                cursor.close()
                logger.log(f"Дані співробітника ID {staff_id} успішно оновлено", "INFO")
                return {"message": "Staff updated successfully"}
            except HTTPException:
                raise
            except Exception as e:
                conn.rollback()
                logger.log(f"Помилка оновлення співробітника: {str(e)}", "ERROR")
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error updating staff: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.delete("/staff/remove")
        async def remove_staff(remove_data: StaffRemoveRequest, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} видаляє співробітника ID: {remove_data.staff_id}", "WARN")
            conn = None
            try:
                conn = await a_getconn()
                cursor = conn.cursor()
                cursor.execute("SELECT username, hospital_id FROM Accounts WHERE id = %s AND role = 'staff'", (remove_data.staff_id,))
                staff = cursor.fetchone()
                if not staff:
                    cursor.close()
                    logger.log(f"Співробітника з ID {remove_data.staff_id} не знайдено", "ERROR")
                    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Staff member not found")
                username, hospital_id = staff
                if hospital_id:
                    queue_db_host = config.get('QUEUE_DB_HOST')
                    queue_db_port = config.get('QUEUE_DB_PORT')
                    async with aiohttp.ClientSession() as session:
                        async with session.delete(f"http://{queue_db_host}:{queue_db_port}/queue-db/doctor/remove", json={"hospital_id": hospital_id, "doctor_id": remove_data.staff_id}, timeout=5) as resp:
                            if resp.status != 200:
                                logger.log(f"Помилка видалення лікаря з queue-db: {await resp.text()}", "WARN")
                cursor.execute("DELETE FROM Accounts WHERE id = %s", (remove_data.staff_id,))
                conn.commit()
                cursor.close()
                logger.log(f"Співробітника {username} видалено", "INFO")
                return {"message": f"Staff member {username} removed successfully"}
            except Exception as e:
                conn.rollback()
                logger.log(f"Помилка видалення співробітника: {str(e)}", "ERROR")
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error removing staff: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.get("/hospitals/{hospital_id}/staff")
        async def list_hospital_staff(hospital_id: int, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} запитує список персоналу лікарні ID: {hospital_id}", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                cursor = conn.cursor()
                cursor.execute("SELECT id FROM Hospitals WHERE id = %s", (hospital_id,))
                if not cursor.fetchone():
                    cursor.close()
                    logger.log(f"Лікарню з ID {hospital_id} не знайдено", "ERROR")
                    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Hospital not found")
                cursor.execute("SELECT id, username, email, position, hired_at, fired_at, created_at FROM Accounts WHERE hospital_id = %s AND role = 'staff' ORDER BY username", (hospital_id,))
                staff_list = cursor.fetchall()
                cursor.close()
                result = [{"id": s[0], "username": s[1], "email": s[2], "position": s[3], "hired_at": s[4], "fired_at": s[5], "created_at": s[6]} for s in staff_list]
                logger.log(f"Знайдено {len(result)} співробітників у лікарні ID {hospital_id}", "INFO")
                return result
            except Exception as e:
                logger.log(f"Помилка отримання списку персоналу: {str(e)}", "ERROR")
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error listing staff: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.put("/room/status")
        async def update_room_status_admin(status_data: AdminRoomStatusUpdateRequest, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} оновлює статус кабінету {status_data.room_number} лікаря {status_data.doctor_id}", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                payload = status_data.dict()
                async with session.put(f"http://{queue_db_host}:{queue_db_port}/queue-db/room/status", json=payload, timeout=5) as resp:
                    if resp.status == 200:
                        return {"message": "Room status updated successfully by admin"}
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка оновлення статусу в queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.get("/rooms/status")
        async def get_all_rooms_status(hospital_id: int, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} запитує статуси всіх кабінетів лікарні {hospital_id}", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/rooms/status", params={"hospital_id": hospital_id}, timeout=5) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка отримання статусів з queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.get("/doctor/{doctor_id}/rooms")
        async def get_doctor_rooms(doctor_id: int, hospital_id: int, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} запитує статуси кабінетів лікаря {doctor_id}", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/doctor/rooms", params={"hospital_id": hospital_id, "doctor_id": doctor_id}, timeout=5) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка отримання кабінетів з queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.get("/queue/user/{queue_id}")
        async def get_queue_user(queue_id: int, hospital_id: int, doctor_id: int, room_number: int, current_admin: dict = Depends(self.get_current_admin)):
            logger.log(f"Адміністратор {current_admin['username']} запитує дані користувача з черги ID {queue_id}", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/queue/user/{queue_id}", params={"hospital_id": hospital_id, "doctor_id": doctor_id, "room_number": room_number}, timeout=5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        user_id = data.get("user_id")
                        created_at = data.get("created_at")
                        pg_conn = None
                        try:
                            pg_conn = await a_getconn()
                            with pg_conn.cursor() as pg_cursor:
                                pg_cursor.execute("SELECT username, email FROM Accounts WHERE id = %s", (user_id,))
                                user = pg_cursor.fetchone()
                                if not user:
                                    raise HTTPException(status_code=404, detail="User not found")
                                username, email = user
                        finally:
                            await a_putconn(pg_conn)
                        position_data = await self._get_queue_position_from_queue_db(hospital_id, doctor_id, room_number, user_id)
                        return {"queue_id": queue_id, "user_id": user_id, "username": username, "email": email, "position": position_data["position"], "created_at": created_at}
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка отримання запису черги з queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        async def _get_queue_position_from_queue_db(self, hospital_id: int, doctor_id: int, room_number: int, user_id: int):
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/queue/position", params={"hospital_id": hospital_id, "doctor_id": doctor_id, "room_number": room_number, "user_id": user_id}, timeout=5) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        return {"position": -1}
        app.include_router(self.router)