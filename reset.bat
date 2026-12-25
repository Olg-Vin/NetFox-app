@echo off
chcp 65001 >nul
cd /d "%~dp0deploy"
echo === Плёнка: полный сброс — база и Kafka будут очищены ===
docker compose down -v
call "%~dp0start.bat"
