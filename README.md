# Smart Car Garage – Localhost

## Run on Windows
1. Extract this ZIP and open the folder in VS Code.
2. Open Terminal.
3. Run `python -m venv venv`
4. Run `venv\Scripts\activate`
5. Run `pip install -r requirements.txt`
6. Run `python app.py`
7. Open http://127.0.0.1:5000

## Project behaviour
- Single dashboard contains the registration form, all submitted cars, statuses and DLQ.
- Fields: customer name, number plate, car colour, car model, service type and notes.
- Duplicate detection uses normalized number plate, not colour. A second request is blocked while the previous request for that plate is Submitted or Processing. A later service visit is allowed after completion or failure.
- The local background worker simulates accepting/creating a service job. It does not physically repair the car.
- Tick the simulated failure checkbox to force 3 failures and move the job to DLQ. Click Retry job to retry manually; manual retry disables the test failure flag.
- Logs are stored in garage.log. SQLite database garage.db is created automatically.

## Assignment mapping
Task submission = form; SQS = Python Queue; Lambda = background worker thread; DynamoDB = SQLite; retry limit = 3; DLQ = SQLite dlq table; CloudWatch = garage.log.
This is a local learning simulation, not actual AWS services. The queue is in memory and queued tasks are lost if the app stops. Run one Flask process only.
