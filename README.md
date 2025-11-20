Init Project
------------

1. python -m venv env
    Info: Create Environment
2. .\env\Scripts\activate
    Info: To Activate python Environment
3. Get-ExecutionPolicy
    Info: If can't run activate script, check execution policy (Restricted). If so, run:
4. Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
5. pip install -r requirements.txt
    Info: Install required packages
6. uvicorn main:app --reload
    Info: Run FastAPI server with auto-reload
7. docker-compose up -d
    Info: Run Redis and ClamAV services in Docker containers
8. uvicorn main:app --reload --port 8000
    Info: Run FastAPI server on port 8000
    To run on debug mode --> uvicorn main:app --reload --port 8000 --debug
9. celery -A tasks.celery_app worker --loglevel=info -Q celery
    or with concurrency: Run on new terminal with environment activated
    celery -A tasks.celery_app worker --loglevel=info -c 2
    Info: Run Celery worker with concurrency of 2
