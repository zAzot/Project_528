from fastapi import APIRouter, HTTPException, status, Form, Depends, Request
from fastapi.responses import HTMLResponse, RedirectResponse
import asyncio
from datetime import datetime
from models import UsernameUpdateRequest, PasswordUpdateRequest, EmailUpdateRequest, AccountDeleteRequest, QueueAddRequest, QueueRemoveRequest, UserResponse, Token, QueuePositionResponse
from helpers import logger, ph, create_access_token, verify_password, config
from database import a_getconn, a_putconn
import aiohttp

class UserRouter:
    def __init__(self, app, get_current_user, get_current_user_without_role_check, connection_pool, manager):
        self.app = app
        self.get_current_user = get_current_user
        self.get_current_user_without_role_check = get_current_user_without_role_check
        self.connection_pool = connection_pool
        self.manager = manager
        self.router = APIRouter(prefix="/user", tags=["user"])
        @self.router.get("/home")
        async def user_home_page(request: Request, current_user: dict = Depends(self.get_current_user)):
            if current_user["role"] != "user":
                raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="User access required")
            return {"message": "stub"}
        @self.router.get("/me", response_model=UserResponse)
        async def get_me(current_user: dict = Depends(self.get_current_user)): return current_user
        @self.router.post("/update-username")
        async def update_username(update_data: UsernameUpdateRequest, current_user: dict = Depends(self.get_current_user)):
            logger.log(f"Спроба зміни username для: {current_user['username']} на {update_data.new_username}", "INFO")
            if not update_data.new_username.isalnum():
                logger.log(f"Username повинен містити тільки літери та цифри", "ERROR")
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Username must be alphanumeric")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT id FROM Accounts WHERE username = %s AND id != %s", (update_data.new_username, current_user["id"]))
                    if cursor.fetchone():
                        logger.log(f"Username {update_data.new_username} вже зайнятий іншим користувачем", "ERROR")
                        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Username already taken by another user")
                    cursor.execute("UPDATE Accounts SET username = %s WHERE id = %s RETURNING email, role", (update_data.new_username, current_user["id"]))
                    updated = cursor.fetchone()
                    conn.commit()
                    if not updated: raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to update username")
                    new_token = create_access_token(data={"sub": updated[0], "role": updated[1]})
                    logger.log(f"Username успішно змінено для: {current_user['username']} на {update_data.new_username}", "INFO")
                    return {"message": "Username updated successfully", "new_username": update_data.new_username, "access_token": new_token, "token_type": "bearer"}
            except HTTPException:
                raise
            except Exception as e:
                conn.rollback()
                logger.log(f"Помилка при зміні username: {str(e)}", "ERROR")
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error updating username: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.post("/update-password", response_model=Token)
        async def update_password(update_data: PasswordUpdateRequest, current_user: dict = Depends(self.get_current_user)):
            logger.log(f"Спроба зміни пароля для: {current_user['username']}", "INFO")
            if not await asyncio.to_thread(ph.verify, current_user["hashed_password"], update_data.old_password):
                logger.log(f"Неправильний старий пароль для: {current_user['username']}", "ERROR")
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Incorrect old password")
            if len(update_data.new_password) < 6: raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="New password must be at least 6 characters")
            new_hashed = await asyncio.to_thread(ph.hash, update_data.new_password)
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("UPDATE Accounts SET password_hash = %s WHERE id = %s RETURNING email, role", (new_hashed, current_user["id"]))
                    updated = cursor.fetchone()
                    conn.commit()
                    if not updated: raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to update password")
                    access_token = create_access_token(data={"sub": updated[0], "role": updated[1]})
                    logger.log(f"Пароль успішно змінено для: {current_user['username']}, згенеровано новий токен", "INFO")
                    return {"access_token": access_token, "token_type": "bearer"}
            finally:
                await a_putconn(conn)
        @self.router.post("/update-email", response_model=Token)
        async def update_email(update_data: EmailUpdateRequest, current_user: dict = Depends(self.get_current_user)):
            logger.log(f"Спроба зміни email для: {current_user['username']} на {update_data.new_email}", "INFO")
            if '@' not in update_data.new_email or '.' not in update_data.new_email: raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid email format")
            if not await asyncio.to_thread(ph.verify, current_user["hashed_password"], update_data.password):
                logger.log(f"Неправильний пароль при зміні email для: {current_user['username']}", "ERROR")
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Incorrect password")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT id FROM Accounts WHERE email = %s AND id != %s", (update_data.new_email, current_user["id"]))
                    if cursor.fetchone():
                        logger.log(f"Email {update_data.new_email} вже використовується іншим користувачем", "ERROR")
                        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Email already in use by another user")
                    cursor.execute("UPDATE Accounts SET email = %s WHERE id = %s RETURNING email, role", (update_data.new_email, current_user["id"]))
                    updated = cursor.fetchone()
                    conn.commit()
                    if not updated: raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to update email")
                    access_token = create_access_token(data={"sub": updated[0], "role": updated[1]})
                    logger.log(f"Email успішно змінено для: {current_user['username']} на {update_data.new_email}, згенеровано новий токен", "INFO")
                    return {"access_token": access_token, "token_type": "bearer"}
            finally:
                await a_putconn(conn)
        @self.router.post("/delete-account")
        async def delete_account(delete_data: AccountDeleteRequest, current_user: dict = Depends(self.get_current_user)):
            logger.log(f"Спроба видалення акаунта: {current_user['username']}", "WARN")
            if not await asyncio.to_thread(ph.verify, current_user["hashed_password"], delete_data.password):
                logger.log(f"Неправильний пароль при видаленні: {current_user['username']}", "ERROR")
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Incorrect password")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("DELETE FROM Accounts WHERE id = %s", (current_user["id"],))
                    conn.commit()
                    logger.log(f"Акаунт успішно видалено: {current_user['username']}", "INFO")
                    return {"message": "Account deleted successfully"}
            finally:
                await a_putconn(conn)
        @self.router.post("/queue/add")
        async def add_to_queue(queue_data: QueueAddRequest, current_user: dict = Depends(self.get_current_user_without_role_check)):
            logger.log(f"Користувач {current_user['username']} додається до черги лікарні {queue_data.hospital_id}, доктора {queue_data.doctor_id}, кабінет {queue_data.room_number}", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                payload = {"hospital_id": queue_data.hospital_id, "doctor_id": queue_data.doctor_id, "room_number": queue_data.room_number, "user_id": current_user["id"]}
                async with session.post(f"http://{queue_db_host}:{queue_db_port}/queue-db/queue/add", json=payload, timeout=5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        queue_id = data["queue_id"]
                        queue_length = data["queue_length"]
                        asyncio.create_task(self.manager.broadcast_queue_update(queue_data.hospital_id, queue_data.doctor_id, {
                            "type": "queue_update",
                            "action": "add",
                            "queue_id": queue_id,
                            "user_id": current_user["id"],
                            "username": current_user["username"],
                            "room_number": queue_data.room_number,
                            "queue_length": queue_length
                        }))
                        return {"message": "Added to queue successfully", "queue_id": queue_id, "queue_length": queue_length}
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка додавання в чергу через queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.get("/queue/position", response_model=QueuePositionResponse)
        async def get_queue_position(hospital_id: int, doctor_id: int, room_number: int, current_user: dict = Depends(self.get_current_user)):
            logger.log(f"Користувач {current_user['username']} запитує позицію в черзі", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/queue/position", params={"hospital_id": hospital_id, "doctor_id": doctor_id, "room_number": room_number, "user_id": current_user["id"]}, timeout=5) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка отримання позиції з queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.post("/queue/remove")
        async def remove_from_queue(queue_data: QueueRemoveRequest, current_user: dict = Depends(self.get_current_user_without_role_check)):
            logger.log(f"Користувач {current_user['username']} виходить з черги", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                payload = {"hospital_id": queue_data.hospital_id, "doctor_id": queue_data.doctor_id, "room_number": queue_data.room_number, "user_id": current_user["id"]}
                async with session.delete(f"http://{queue_db_host}:{queue_db_port}/queue-db/queue/remove", json=payload, timeout=5) as resp:
                    if resp.status == 200:
                        asyncio.create_task(self.manager.broadcast_queue_update(queue_data.hospital_id, queue_data.doctor_id, {
                            "type": "queue_update",
                            "action": "remove",
                            "user_id": current_user["id"],
                            "username": current_user["username"],
                            "room_number": queue_data.room_number
                        }))
                        return {"message": "Removed from queue successfully"}
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка видалення з черги через queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)