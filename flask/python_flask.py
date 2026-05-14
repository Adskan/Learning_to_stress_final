from flask import Flask, request, abort

app = Flask(__name__)


@app.route("/", methods=["GET", "POST", "CONNECT"])
def index():
    if request.method == "CONNECT":
        return "HTTP CONNECT Received", 200
    if request.method == "GET":
        return "Hello, Flask!", 200
    if request.method == "POST":
        payload = request.get_json(silent=True)
        return {"received": payload or {}}, 200

    return "Method not allowed", 405

@app.route("/under", methods= ["GET"])
def under():
    if request.method == "GET":
        return "Other endpoint", 200

    return "Method not allowed", 405

if __name__ == "__main__":
    # Bind to port 80 to match dataset target if desired
    app.run(host="0.0.0.0", port=80, debug=True)
