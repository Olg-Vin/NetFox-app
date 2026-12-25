@echo off
chcp 65001 >nul
title Plenka
cd /d "%~dp0deploy"
echo === Plenka: проверяю Docker ===
docker version >nul 2>&1
if errorlevel 1 (
  echo Docker не запущен. Откройте Docker Desktop, дождитесь зелёного статуса и запустите этот файл снова.
  pause
  exit /b 1
)
echo === Сборка и запуск (первый раз 3-6 минут) ===
docker compose up -d --build
if errorlevel 1 (
  echo Не удалось поднять контейнеры, см. ошибку выше.
  pause
  exit /b 1
)
echo === Жду, пока поднимется сайт ===
set n=0
:wait
set /a n+=1
if %n% gtr 60 (
  echo Сайт не ответил за 3 минуты. Логи: docker compose logs gateway identity
  pause
  exit /b 1
)
curl -sf http://localhost:8080/api/genres >nul 2>&1
if errorlevel 1 (
  timeout /t 3 >nul
  goto wait
)
curl -sf http://localhost:8080/api/auth/session >nul 2>&1
if errorlevel 1 (
  timeout /t 3 >nul
  goto wait
)
echo === Наполняю каталог ===
set s=0
:seed
set /a s+=1
docker run --rm --network plenka_default -v "%~dp0scripts:/s:ro" python:3.12-alpine python /s/seed.py http://gateway:8080 admin@plenka.local admin12345
if errorlevel 1 if %s% lss 5 (
  echo Сервисы ещё стартуют, повторяю через 10 секунд...
  timeout /t 10 >nul
  goto seed
)
echo.
echo Готово: http://localhost:8080
echo Админ: admin@plenka.local / admin12345
echo Карта для оплаты: 4242 4242 4242 4242
start "" http://localhost:8080
pause
