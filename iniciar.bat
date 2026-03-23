@echo off
title Claudio Trading Bot
cd /d "C:\Users\Imazz\Claudio"

:loop
echo.
echo  ================================
echo   Claudio Trading Bot - ACTIVO
echo  ================================
echo.
python claudio_bot.py
echo.
echo  Bot detenido. Reiniciando en 15 segundos...
echo  (Cerrá esta ventana para apagarlo definitivamente)
echo.
timeout /t 15 /nobreak
goto loop
