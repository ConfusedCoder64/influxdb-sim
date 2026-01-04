@echo off
echo Starting OPC UA Server...
start "OPC-UA-SERVER" python opcua_server.py

echo Waiting for server to initialize...
timeout /t 3 /nobreak > nul

echo Starting InfluxDB Client...
start "INFLUX-CLIENT" cmd /c "python multidevice_timed_batched_client.py > log_client.txt 2>&1"

echo.
echo Monitoring live logs for Client...
start powershell -Command "Get-Content log_client.txt -Wait"

pause