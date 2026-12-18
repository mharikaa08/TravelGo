import datetime
import hmac
import logging
import os
import re
import secrets
import uuid
from decimal import Decimal
from functools import wraps

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import BotoCoreError, ClientError
from flask import (
    Flask,
    abort,
    flash,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("travelgo")

app = Flask(__name__)

_secret_key = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _secret_key:
    _secret_key = secrets.token_hex(32)
    logger.warning(
        "FLASK_SECRET_KEY is not set. Using a temporary random key for this process."
    )

app.secret_key = _secret_key
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
USERS_TABLE_NAME = os.environ.get("USERS_TABLE", "TravelGo_Users").strip() or "TravelGo_Users"
BOOKINGS_TABLE_NAME = os.environ.get("BOOKINGS_TABLE", "TravelGo_Bookings").strip() or "TravelGo_Bookings"
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
VALID_CATEGORIES = ("Bus", "Train", "Flight", "Hotel")

# Synthetic sample travel catalog across buses, trains, flights, and hotels
TRAVEL_OPTIONS = [
    {
        "item_id": "BUS-101",
        "category": "Bus",
        "provider": "MetroCoach",
        "title": "MetroCoach Express",
        "origin": "New York",
        "destination": "Boston",
        "departure_time": "08:30 AM",
        "duration": "4h 30m",
        "price": 35,
        "capacity": 40,
        "unit_label": "Seat(s)",
    },
    {
        "item_id": "BUS-102",
        "category": "Bus",
        "provider": "LoneStar Lines",
        "title": "LoneStar Dayliner",
        "origin": "Austin",
        "destination": "Dallas",
        "departure_time": "10:15 AM",
        "duration": "3h 20m",
        "price": 28,
        "capacity": 40,
        "unit_label": "Seat(s)",
    },
    {
        "item_id": "BUS-103",
        "category": "Bus",
        "provider": "Pacific Shuttle",
        "title": "Coastal Breeze Bus",
        "origin": "Los Angeles",
        "destination": "San Diego",
        "departure_time": "01:00 PM",
        "duration": "2h 45m",
        "price": 24,
        "capacity": 35,
        "unit_label": "Seat(s)",
    },
    {
        "item_id": "TRN-201",
        "category": "Train",
        "provider": "Northeast Rail",
        "title": "Northeast Regional 140",
        "origin": "New York",
        "destination": "Washington DC",
        "departure_time": "09:00 AM",
        "duration": "3h 15m",
        "price": 68,
        "capacity": 60,
        "unit_label": "Seat(s)",
    },
    {
        "item_id": "TRN-202",
        "category": "Train",
        "provider": "Heartland Rail",
        "title": "Midwest Corridor 302",
        "origin": "Chicago",
        "destination": "St. Louis",
        "departure_time": "11:45 AM",
        "duration": "5h 10m",
        "price": 52,
        "capacity": 60,
        "unit_label": "Seat(s)",
    },
    {
        "item_id": "TRN-203",
        "category": "Train",
        "provider": "Cascade Rail",
        "title": "Cascades Scenic Train",
        "origin": "Seattle",
        "destination": "Portland",
        "departure_time": "02:30 PM",
        "duration": "3h 30m",
        "price": 44,
        "capacity": 55,
        "unit_label": "Seat(s)",
    },
    {
        "item_id": "FLT-301",
        "category": "Flight",
        "provider": "SkyJet",
        "title": "SkyJet Flight SJ-402",
        "origin": "New York",
        "destination": "Chicago",
        "departure_time": "07:45 AM",
        "duration": "2h 25m",
        "price": 165,
        "capacity": 30,
        "unit_label": "Passenger(s)",
    },
    {
        "item_id": "FLT-302",
        "category": "Flight",
        "provider": "Horizon Air",
        "title": "Horizon Flight HZ-118",
        "origin": "San Francisco",
        "destination": "Seattle",
        "departure_time": "12:10 PM",
        "duration": "2h 05m",
        "price": 139,
        "capacity": 30,
        "unit_label": "Passenger(s)",
    },
    {
        "item_id": "FLT-303",
        "category": "Flight",
        "provider": "SunWing",
        "title": "SunWing Flight SW-225",
        "origin": "Miami",
        "destination": "Atlanta",
        "departure_time": "04:20 PM",
        "duration": "1h 55m",
        "price": 120,
        "capacity": 30,
        "unit_label": "Passenger(s)",
    },
    {
        "item_id": "HTL-401",
        "category": "Hotel",
        "provider": "Harbor Stays",
        "title": "Harbor View Inn",
        "origin": "Boston",
        "destination": "Boston",
        "departure_time": "Check-in 03:00 PM",
        "duration": "1 Night",
        "price": 115,
        "capacity": 20,
        "unit_label": "Room(s)",
    },
    {
        "item_id": "HTL-402",
        "category": "Hotel",
        "provider": "Capitol Hospitality",
        "title": "Capitol Comfort Suites",
        "origin": "Washington DC",
        "destination": "Washington DC",
        "departure_time": "Check-in 03:00 PM",
        "duration": "1 Night",
        "price": 130,
        "capacity": 20,
        "unit_label": "Room(s)",
    },
    {
        "item_id": "HTL-403",
        "category": "Hotel",
        "provider": "Lakefront Hotels",
        "title": "Downtown Lakefront Hotel",
        "origin": "Chicago",
        "destination": "Chicago",
        "departure_time": "Check-in 02:00 PM",
        "duration": "1 Night",
        "price": 105,
        "capacity": 25,
        "unit_label": "Room(s)",
    },
]

TRAVEL_INDEX = {item["item_id"]: item for item in TRAVEL_OPTIONS}


# ---------------------------------------------------------------------------
# AWS Helpers (Boto3 uses EC2 IAM Role credentials automatically)
# ---------------------------------------------------------------------------
def get_dynamodb_resource():
    return boto3.resource("dynamodb", region_name=AWS_REGION)


def get_users_table():
    return get_dynamodb_resource().Table(USERS_TABLE_NAME)


def get_bookings_table():
    return get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)


def get_sns_client():
    return boto3.client("sns", region_name=AWS_REGION)


def publish_booking_alert(booking, event_type):
    """Publish a non-sensitive booking status alert to the shared SNS topic."""
    if not SNS_TOPIC_ARN:
        return False, "SNS_TOPIC_ARN is not configured; email alert was skipped."

    route_text = (
        booking["destination"]
        if booking["category"] == "Hotel"
        else f"{booking['origin']} -> {booking['destination']}"
    )
    subject = f"TravelGo Booking {event_type}: {booking['booking_id']}"
    message = (
        f"TravelGo Booking Update\n"
        f"-----------------------\n"
        f"Status: {event_type}\n"
        f"Booking Reference: {booking['booking_id']}\n"
        f"Category: {booking['category']}\n"
        f"Service: {booking['title']} ({booking['item_id']})\n"
        f"Route / Location: {route_text}\n"
        f"Travel Date: {booking['travel_date']}\n"
        f"Quantity: {booking['quantity']}\n"
        f"Total Price: ${booking['total_price']}\n"
        f"Updated At (UTC): {booking['updated_at']}\n"
        f"\nNote: Shared demo notification topic (no private user details included)."
    )

    try:
        get_sns_client().publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=message,
        )
        return True, "Real-time SNS email alert sent."
    except (ClientError, BotoCoreError) as exc:
        logger.error("SNS publish failed: %s", exc)
        return False, f"SNS alert could not be sent ({exc})."


# ---------------------------------------------------------------------------
# Security & Validation Helpers
# ---------------------------------------------------------------------------
def get_or_create_csrf_token():
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


def verify_csrf_token():
    session_token = session.get("_csrf_token", "")
    form_token = request.form.get("csrf_token", "")
    if not session_token or not form_token:
        abort(400, description="Missing CSRF token.")
    if not hmac.compare_digest(session_token, form_token):
        abort(400, description="Invalid CSRF token.")


@app.context_processor
def inject_template_globals():
    return {
        "csrf_token": get_or_create_csrf_token,
        "current_user": (
            {
                "email": session.get("user_email"),
                "name": session.get("user_name"),
                "role": session.get("user_role"),
            }
            if session.get("user_email")
            else None
        ),
        "today_iso": datetime.date.today().isoformat(),
    }


def login_required(view_func):
    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login"))
        return view_func(*args, **kwargs)

    return wrapped


def parse_travel_date(date_str):
    try:
        parsed = datetime.date.fromisoformat(date_str.strip())
    except (ValueError, AttributeError):
        return None
    if parsed < datetime.date.today():
        return None
    return parsed.isoformat()


def scan_confirmed_bookings():
    """Return all CONFIRMED bookings (used to compute lab availability)."""
    table = get_bookings_table()
    items = []
    response = table.scan(FilterExpression=Attr("status").eq("CONFIRMED"))
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        response = table.scan(
            FilterExpression=Attr("status").eq("CONFIRMED"),
            ExclusiveStartKey=response["LastEvaluatedKey"],
        )
        items.extend(response.get("Items", []))
    return items


def fetch_user_bookings(user_email):
    """Return all bookings belonging to the specified user."""
    table = get_bookings_table()
    items = []
    response = table.scan(FilterExpression=Attr("user_email").eq(user_email))
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        response = table.scan(
            FilterExpression=Attr("user_email").eq(user_email),
            ExclusiveStartKey=response["LastEvaluatedKey"],
        )
        items.extend(response.get("Items", []))
    items.sort(key=lambda row: row.get("created_at", ""), reverse=True)
    return items


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.route("/health", methods=["GET"])
def health():
    return {"status": "ok", "region": AWS_REGION}, 200


@app.route("/", methods=["GET"])
def index():
    category = request.args.get("category", "All").strip()
    query = request.args.get("q", "").strip()
    default_date = (datetime.date.today() + datetime.timedelta(days=1)).isoformat()
    raw_date = request.args.get("travel_date", default_date).strip() or default_date
    selected_date = parse_travel_date(raw_date) or default_date

    filtered_options = []
    q_lower = query.lower()
    for item in TRAVEL_OPTIONS:
        if category != "All" and category in VALID_CATEGORIES and item["category"] != category:
            continue
        if q_lower:
            searchable = " ".join(
                [
                    item["item_id"],
                    item["category"],
                    item["provider"],
                    item["title"],
                    item["origin"],
                    item["destination"],
                ]
            ).lower()
            if q_lower not in searchable:
                continue
        filtered_options.append(dict(item))

    aws_warning = None
    booked_counts = {}
    user_active_keys = set()

    try:
        confirmed = scan_confirmed_bookings()
        for row in confirmed:
            if row.get("travel_date") == selected_date:
                item_id = row.get("item_id", "")
                qty = int(row.get("quantity", 0))
                booked_counts[item_id] = booked_counts.get(item_id, 0) + qty
                if session.get("user_email") and row.get("user_email") == session.get("user_email"):
                    user_active_keys.add(item_id)
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Could not read DynamoDB bookings for availability: %s", exc)
        aws_warning = (
            "DynamoDB connection check failed. Verify IAM role, region, and table names "
            f"({USERS_TABLE_NAME}, {BOOKINGS_TABLE_NAME})."
        )

    for item in filtered_options:
        used = booked_counts.get(item["item_id"], 0)
        item["remaining"] = max(0, item["capacity"] - used)
        item["already_booked_by_user"] = item["item_id"] in user_active_keys

    return render_template(
        "index.html",
        options=filtered_options,
        selected_category=category,
        search_query=query,
        selected_date=selected_date,
        categories=VALID_CATEGORIES,
        aws_warning=aws_warning,
    )


@app.route("/register", methods=["GET", "POST"])
def register():
    if session.get("user_email"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        verify_csrf_token()
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        if len(full_name) < 2:
            flash("Please enter your full name (at least 2 characters).", "danger")
            return render_template("register.html", full_name=full_name, email=email)
        if not EMAIL_REGEX.match(email):
            flash("Please enter a valid email address.", "danger")
            return render_template("register.html", full_name=full_name, email=email)
        if len(password) < 6:
            flash("Password must be at least 6 characters long.", "danger")
            return render_template("register.html", full_name=full_name, email=email)
        if password != confirm_password:
            flash("Passwords do not match.", "danger")
            return render_template("register.html", full_name=full_name, email=email)

        now_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
        user_item = {
            "email": email,
            "full_name": full_name,
            "password_hash": generate_password_hash(password),
            "role": "traveller",
            "created_at": now_utc,
        }

        try:
            get_users_table().put_item(
                Item=user_item,
                ConditionExpression="attribute_not_exists(email)",
            )
        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code", "")
            if error_code == "ConditionalCheckFailedException":
                flash("An account with this email already exists. Please log in.", "warning")
                return redirect(url_for("login"))
            logger.error("DynamoDB register error: %s", exc)
            flash("Could not create account due to an AWS DynamoDB error.", "danger")
            return render_template("register.html", full_name=full_name, email=email)
        except BotoCoreError as exc:
            logger.error("Boto3 register error: %s", exc)
            flash("AWS connection error while registering user.", "danger")
            return render_template("register.html", full_name=full_name, email=email)

        flash("Registration successful! You can now log in.", "success")
        return redirect(url_for("login"))

    return render_template("register.html", full_name="", email="")


@app.route("/login", methods=["GET", "POST"])
def login():
    if session.get("user_email"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        verify_csrf_token()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Email and password are required.", "danger")
            return render_template("login.html", email=email)

        try:
            response = get_users_table().get_item(Key={"email": email})
        except (ClientError, BotoCoreError) as exc:
            logger.error("DynamoDB login error: %s", exc)
            flash("Could not verify credentials due to an AWS DynamoDB error.", "danger")
            return render_template("login.html", email=email)

        user = response.get("Item")
        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email or password.", "danger")
            return render_template("login.html", email=email)

        session.clear()
        session["user_email"] = user["email"]
        session["user_name"] = user.get("full_name", "Traveller")
        session["user_role"] = user.get("role", "traveller")
        get_or_create_csrf_token()

        flash(f"Welcome back, {session['user_name']}!", "success")
        return redirect(url_for("index"))

    return render_template("login.html", email="")


@app.route("/logout", methods=["POST"])
@login_required
def logout():
    verify_csrf_token()
    session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("index"))


@app.route("/book", methods=["POST"])
@login_required
def book():
    verify_csrf_token()

    item_id = request.form.get("item_id", "").strip()
    raw_date = request.form.get("travel_date", "").strip()
    raw_qty = request.form.get("quantity", "1").strip()

    item = TRAVEL_INDEX.get(item_id)
    if not item:
        flash("Selected travel option was not found.", "danger")
        return redirect(url_for("index"))

    travel_date = parse_travel_date(raw_date)
    if not travel_date:
        flash("Please choose a valid travel date (today or later).", "danger")
        return redirect(url_for("index"))

    try:
        quantity = int(raw_qty)
    except ValueError:
        flash("Quantity must be a whole number.", "danger")
        return redirect(url_for("index"))

    if quantity < 1 or quantity > 10:
        flash("You can book between 1 and 10 units per reservation.", "danger")
        return redirect(url_for("index"))

    user_email = session["user_email"]
    user_name = session.get("user_name", "Traveller")

    try:
        confirmed = scan_confirmed_bookings()
        booked_for_item_date = 0
        for existing in confirmed:
            if existing.get("item_id") == item_id and existing.get("travel_date") == travel_date:
                if existing.get("user_email") == user_email:
                    flash(
                        f"You already have a confirmed booking for {item['title']} on {travel_date}.",
                        "warning",
                    )
                    return redirect(url_for("dashboard"))
                booked_for_item_date += int(existing.get("quantity", 0))

        remaining = item["capacity"] - booked_for_item_date
        if quantity > remaining:
            flash(
                f"Only {max(0, remaining)} remaining for {item['title']} on {travel_date}.",
                "danger",
            )
            return redirect(url_for("index", travel_date=travel_date))

        now_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
        booking_id = f"TG-{travel_date.replace('-', '')}-{uuid.uuid4().hex[:6].upper()}"
        unit_price = Decimal(str(item["price"]))
        total_price = unit_price * quantity

        booking_record = {
            "booking_id": booking_id,
            "user_email": user_email,
            "user_name": user_name,
            "item_id": item["item_id"],
            "category": item["category"],
            "title": item["title"],
            "origin": item["origin"],
            "destination": item["destination"],
            "travel_date": travel_date,
            "quantity": quantity,
            "unit_price": unit_price,
            "total_price": total_price,
            "status": "CONFIRMED",
            "created_at": now_utc,
            "updated_at": now_utc,
        }

        get_bookings_table().put_item(
            Item=booking_record,
            ConditionExpression="attribute_not_exists(booking_id)",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.error("DynamoDB booking error: %s", exc)
        flash("Booking failed due to an AWS DynamoDB error.", "danger")
        return redirect(url_for("index"))

    sns_ok, sns_msg = publish_booking_alert(booking_record, "CONFIRMED")
    flash(
        f"Booking {booking_id} confirmed! {sns_msg}",
        "success" if sns_ok else "warning",
    )
    return redirect(url_for("dashboard"))


@app.route("/dashboard", methods=["GET"])
@login_required
def dashboard():
    user_email = session["user_email"]
    bookings = []
    aws_warning = None

    try:
        bookings = fetch_user_bookings(user_email)
    except (ClientError, BotoCoreError) as exc:
        logger.error("DynamoDB dashboard error: %s", exc)
        aws_warning = "Could not load your bookings from DynamoDB. Check IAM permissions and table name."

    return render_template(
        "dashboard.html",
        bookings=bookings,
        aws_warning=aws_warning,
        sns_configured=bool(SNS_TOPIC_ARN),
    )


@app.route("/cancel/<booking_id>", methods=["POST"])
@login_required
def cancel_booking(booking_id):
    verify_csrf_token()
    user_email = session["user_email"]
    table = get_bookings_table()

    try:
        resp = table.get_item(Key={"booking_id": booking_id})
        booking = resp.get("Item")
        if not booking:
            flash("Booking record not found.", "danger")
            return redirect(url_for("dashboard"))

        # Server-side ownership check
        if booking.get("user_email") != user_email:
            flash("You are not authorized to cancel this booking.", "danger")
            return redirect(url_for("dashboard"))

        if booking.get("status") != "CONFIRMED":
            flash("Only confirmed bookings can be cancelled.", "warning")
            return redirect(url_for("dashboard"))

        now_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
        updated = table.update_item(
            Key={"booking_id": booking_id},
            UpdateExpression="SET #st = :cancelled, updated_at = :now",
            ConditionExpression="attribute_exists(booking_id) AND user_email = :email AND #st = :confirmed",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":cancelled": "CANCELLED",
                ":now": now_utc,
                ":email": user_email,
                ":confirmed": "CONFIRMED",
            },
            ReturnValues="ALL_NEW",
        )
        updated_booking = updated.get("Attributes", booking)
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "")
        if error_code == "ConditionalCheckFailedException":
            flash("This booking could not be cancelled (already cancelled or unauthorized).", "warning")
            return redirect(url_for("dashboard"))
        logger.error("DynamoDB cancel error: %s", exc)
        flash("Cancellation failed due to an AWS DynamoDB error.", "danger")
        return redirect(url_for("dashboard"))
    except BotoCoreError as exc:
        logger.error("Boto3 cancel error: %s", exc)
        flash("AWS connection error while cancelling booking.", "danger")
        return redirect(url_for("dashboard"))

    sns_ok, sns_msg = publish_booking_alert(updated_booking, "CANCELLED")
    flash(
        f"Booking {booking_id} cancelled. {sns_msg}",
        "info" if sns_ok else "warning",
    )
    return redirect(url_for("dashboard"))


if __name__ == "__main__":
    # Lab-only fallback; on EC2 run via: gunicorn --bind 0.0.0.0:8000 app:app
    app.run(host="0.0.0.0", port=8000, debug=False)
