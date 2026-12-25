@echo off
chcp 65001 >nul
cd /d "%~dp0deploy"
docker compose down
echo Остановлено. Данные сохранены; чтобы стереть и базу: docker compose down -v
pause
