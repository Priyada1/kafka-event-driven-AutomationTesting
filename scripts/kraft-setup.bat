@echo off
REM One-time KRaft setup for Apache Kafka (Windows).
REM Run this once before starting Kafka with config\kraft\server.properties.
REM
REM Set KAFKA_HOME to your Kafka install directory, e.g.:
REM   set KAFKA_HOME=C:\kafka
REM Then run: scripts\kraft-setup.bat
REM

if "%KAFKA_HOME%"=="" (
  echo KAFKA_HOME is not set. Using default: C:\kafka
  set "KAFKA_HOME=C:\kafka"
)

if not exist "%KAFKA_HOME%" (
  echo Error: Kafka directory not found: %KAFKA_HOME%
  echo   - Install Kafka and extract it to a directory (e.g. C:\kafka^)
  echo   - Set KAFKA_HOME: set KAFKA_HOME=C:\path\to\kafka
  exit /b 1
)

set "BIN=%KAFKA_HOME%\bin\windows"
set "STORAGE=%BIN%\kafka-storage.bat"
set "CONFIG=%KAFKA_HOME%\config\kraft\server.properties"

if not exist "%STORAGE%" (
  echo Error: kafka-storage.bat not found at %STORAGE%
  echo   Check that KAFKA_HOME points to the Kafka root (containing bin\ and config\^).
  exit /b 1
)

if not exist "%CONFIG%" (
  echo Error: KRaft config not found at %CONFIG%
  exit /b 1
)

echo Using KAFKA_HOME=%KAFKA_HOME%
echo Generating cluster ID...
for /f "delims=" %%i in ('"%STORAGE%" random-uuid') do set "KAFKA_CLUSTER_ID=%%i"
echo Cluster ID: %KAFKA_CLUSTER_ID%
echo Formatting storage...
"%STORAGE%" format -t %KAFKA_CLUSTER_ID% -c %CONFIG%
echo.
echo KRaft one-time setup complete. Start Kafka with:
echo   %BIN%\kafka-server-start.bat %CONFIG%
