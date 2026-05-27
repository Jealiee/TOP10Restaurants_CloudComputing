from flask import Flask, jsonify
import subprocess

app = Flask(__name__)

@app.route('/run-spark', methods=['GET'])
def run_real_spark():
    try:
        # The Server runs the command "spark-submit spark.py" (assuming the Julia file is named spark.py)
        # capture_output=True "captures" anything printed by Spark (i.e., the Top 10 results)
        result = subprocess.run(
            ["spark-submit", "spark.py"], 
            capture_output=True, 
            text=True, 
            check=True
        )
        
        # If everything goes well, return success and the actual output!
        return jsonify({
            "status": "success", 
            "framework": "Spark",
            "message": "Spark analysis completed successfully!",
            "output": result.stdout 
        })
        
    except subprocess.CalledProcessError as e:
        # If something crashes in the Julia code (e.g., it can't find the .json files),
        # we catch the error and return it so we know what went wrong.
        return jsonify({
            "status": "error", 
            "framework": "Spark",
            "message": "An error occurred during the Spark job execution.",
            "error_details": e.stderr
        }), 500
    except FileNotFoundError:
        # If the system cannot find the spark-submit command at all
        return jsonify({
            "status": "error", 
            "framework": "Spark",
            "message": "Command 'spark-submit' not found. Make sure Spark is installed on the system."
        }), 500

if __name__ == '__main__':
    # The Server listens on all IPs on port 5000
    app.run(host='0.0.0.0', port=5000)