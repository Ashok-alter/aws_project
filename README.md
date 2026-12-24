# Smart Car Garage

Flask application using DynamoDB for service requests and dead-letter records, and
an SQS FIFO queue for background processing.

## AWS resources

The defaults match the resource names and SQS URL provided for this deployment:

- Region: `ap-southeast-2`
- DynamoDB table `ServiceRequests`, partition key `id` (String)
- DynamoDB table `DeadLetterJobs`, partition key `task_id` (String)
- FIFO queue: `https://sqs.ap-southeast-2.amazonaws.com/516216669493/CarQ.fifo`

Set `AWS_REGION`, `REQUESTS_TABLE`, `DLQ_TABLE`, and `SQS_QUEUE_URL` environment
variables to override these defaults.

### EC2 IAM role

Attach an IAM role to the EC2 instance; do not put AWS access keys in `app.py` or
on the server. The role needs these permissions, scoped to the two tables and
the queue:

- DynamoDB: `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, and `Scan`
- SQS: `SendMessage`, `ReceiveMessage`, `DeleteMessage`, and
  `ChangeMessageVisibility`

For the resource ARNs, use the region/account from your AWS resources, for
example:

- `arn:aws:dynamodb:ap-southeast-2:516216669493:table/ServiceRequests`
- `arn:aws:dynamodb:ap-southeast-2:516216669493:table/DeadLetterJobs`
- `arn:aws:sqs:ap-southeast-2:516216669493:CarQ.fifo`

The SQS queue must be FIFO and in the same region. The app handles its three
processing attempts and stores exhausted jobs in the `DeadLetterJobs` DynamoDB
table. If the SQS source queue has a redrive policy, make sure it will not move
messages away before the app can finish its retry handling.

## Run locally

1. Create and activate a virtual environment.
2. Install dependencies with `pip install -r requirements.txt`.
3. Configure AWS credentials using a local AWS profile or environment-based
   credentials; never commit credentials.
4. Run `python app.py`.
5. Open http://127.0.0.1:5000.

## Run on EC2

1. Create the tables and FIFO queue above, then attach the least-privilege
   instance role to the EC2 instance.
2. Install Python 3 and copy this project to the instance.
3. Create a virtual environment and run `pip install -r requirements.txt`.
4. Set these environment variables in the service configuration:

   ```text
   AWS_REGION=ap-southeast-2
   REQUESTS_TABLE=ServiceRequests
   DLQ_TABLE=DeadLetterJobs
   SQS_QUEUE_URL=https://sqs.ap-southeast-2.amazonaws.com/516216669493/CarQ.fifo
   SECRET_KEY=<a long random value>
   PORT=5000
   ```

5. Start the production server with:

   ```sh
   gunicorn --bind 0.0.0.0:5000 --workers 1 app:app
   ```

6. For a temporary connectivity check, allow inbound TCP port 5000 only from
   your own IP in the EC2 security group, then visit
   `http://<EC2-public-IP>:5000`. For a public production site, use a domain,
   HTTPS via a reverse proxy/load balancer, and authentication before allowing
   general internet access.

The dashboard displays customer and vehicle information and currently has no
login protection. Do not expose it publicly until authentication and HTTPS are
configured. The SQLite database from the previous local demo is not migrated;
the AWS-backed app reads and writes the DynamoDB tables.

The worker runs in the Flask process. Keep one Gunicorn worker process unless
you intentionally configure and operate multiple queue consumers.
