:: Kill Last run Prefect database instance to prevent locking db
echo.
echo Kill Last run Prefect database instance...
del %USERPROFILE%\.prefect\prefect.db

:: Activate (venv) virtual environment
@echo off
call venv\Scripts\activate

:: Install Python libraries
pip install -r requirements.txt

:: Confirm activation
echo.
echo venv activated...

:: Prefect Commands
:: ====================================
:: ====================================
:: echo.
:: echo "Stop Prefect server..."
:: prefect server stop

echo.
echo Starting Prefect server...
prefect server start

