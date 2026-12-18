# TravelGo — Cloud Travel Booking Platform on AWS

A beginner-friendly Flask web application where travellers can register, log in, search buses, trains, flights, and hotels in one place, create bookings, and cancel reservations with DynamoDB storage, SNS email alerts, IAM role authentication, and EC2 hosting.

## Repository Structure

```text
TravelGo/
├── templates/
│   ├── index.html
│   ├── login.html
│   ├── register.html
│   └── dashboard.html
├── app.py
├── requirements.txt
├── README.md
└── .gitignore
```

## AWS Resources Required (`us-east-1`)

1. **DynamoDB Tables**
   - `TravelGo_Users` — Partition key: `email` (String)
   - `TravelGo_Bookings` — Partition key: `booking_id` (String)
2. **SNS Topic**
   - `TravelGo_Booking_Alerts` (Standard topic with a confirmed Email subscription)
3. **IAM Policy & Role**
   - Policy `TravelGo_EC2_Policy` attached to EC2 role `TravelGo_EC2_Role`
4. **EC2 Instance**
   - Ubuntu Server 24.04 LTS (`t2.micro` or `t3.micro`), IAM role `TravelGo_EC2_Role` attached, Security Group allowing TCP `22` and TCP `8000` from your IP address only.

## Setup & Run Commands (on EC2)

```bash
git clone https://github.com/<your-username>/TravelGo.git
cd TravelGo
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Set environment variables (replace placeholders with your values):

```bash
export AWS_REGION="us-east-1"
export USERS_TABLE="TravelGo_Users"
export BOOKINGS_TABLE="TravelGo_Bookings"
export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:<YOUR_ACCOUNT_ID>:TravelGo_Booking_Alerts"
export FLASK_SECRET_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
```

Run the web server in the foreground:

```bash
gunicorn --bind 0.0.0.0:8000 app:app
```

Open `http://<EC2_PUBLIC_IP>:8000` in your browser. Press `Ctrl+C` in the terminal to stop the server.

## Lab Notes

- **Shared SNS Topic:** Confirmations and cancellations publish non-sensitive booking summaries (no passwords or private user details) to `TravelGo_Booking_Alerts`. All confirmed subscribers on that topic receive the alerts.
- **HTTP Testing Only:** Running Gunicorn directly on port `8000` over HTTP is for synthetic student lab testing. Production deployments require HTTPS (e.g., via an Application Load Balancer or reverse proxy with TLS).
