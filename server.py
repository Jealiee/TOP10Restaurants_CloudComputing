from flask import Flask, jsonify, request
import subprocess
import time
import uuid
import psutil

app = Flask(__name__)
jobs = {}

def build_hadoop_cmd(review_file, top_n, min_reviews, reducers):
    return [
        "hadoop", "jar", "yelp-pipeline.jar",
        "it.unipi.cloud.yelp.YelpRestaurantPipeline",
        "/user/hadoop/yelp/input/restaurant_business.json",
        f"/user/hadoop/yelp/input/{review_file}",
        "/user/hadoop/yelp/temp_output",
        "/user/hadoop/yelp/final_output",
        str(top_n),
        str(min_reviews),
        str(reducers)
    ]

def build_spark_cmd(review_file, top_n, min_reviews):
    return [
        "bash", "-lc",
        f"REVIEW_FILE={review_file} TOP_N={top_n} MIN_REVIEWS={min_reviews} spark-submit spark.py"
    ]


def run_job(job_id, framework, review_file, top_n, min_reviews, reducers):
    start = time.time()
    jobs[job_id]["status"] = "running"

    try:
        if framework == "hadoop":
            subprocess.run(
                "hdfs dfs -rm -r -f /user/hadoop/yelp/temp_output /user/hadoop/yelp/final_output",
                shell=True
            )
            cmd = build_hadoop_cmd(review_file, top_n, min_reviews, reducers)
        else:
            cmd = build_spark_cmd(review_file, top_n, min_reviews)

        log_file = f"/tmp/{framework}_{job_id}.log"

        with open(log_file, "w") as log:
            process = subprocess.Popen(
                cmd,
                stdout=log,
                stderr=log,
                text=True
            )

            ps_process = psutil.Process(process.pid)
            max_memory_mb = 0
            cpu_samples = []

            while process.poll() is None:
                try:
                    mem_mb = ps_process.memory_info().rss / (1024 * 1024)
                    max_memory_mb = max(max_memory_mb, mem_mb)
                    cpu_samples.append(ps_process.cpu_percent(interval=1))
                except Exception:
                    pass

            process.wait()

        elapsed = round(time.time() - start, 2)
        avg_cpu = round(sum(cpu_samples) / len(cpu_samples), 2) if cpu_samples else 0

        with open(log_file, "r") as log:
            log_text = log.read()[-10000:]

        jobs[job_id]["status"] = "completed" if process.returncode == 0 else "failed"
        jobs[job_id]["elapsed_seconds"] = elapsed
        jobs[job_id]["stdout"] = log_text
        jobs[job_id]["stderr"] = ""
        jobs[job_id]["max_memory_mb"] = round(max_memory_mb, 2)
        jobs[job_id]["avg_cpu_percent"] = avg_cpu

    except Exception as e:
        jobs[job_id]["status"] = "failed"
        jobs[job_id]["elapsed_seconds"] = round(time.time() - start, 2)
        jobs[job_id]["stdout"] = ""
        jobs[job_id]["stderr"] = str(e)
        jobs[job_id]["max_memory_mb"] = None
        jobs[job_id]["avg_cpu_percent"] = None


def parse_hadoop_results():
    result = subprocess.run(
        "hdfs dfs -cat /user/hadoop/yelp/final_output/part-r-*",
        shell=True,
        capture_output=True,
        text=True,
        check=True
    )

    rows = []
    for line in result.stdout.splitlines():
        if line.startswith("rank") or not line.strip():
            continue

        parts = line.split("\t")
        if len(parts) >= 7:
            rows.append({
                "rank": int(parts[0]),
                "avg_rating": float(parts[1]),
                "num_reviews": int(parts[2]),
                "name": parts[3],
                "city": parts[4],
                "state": parts[5],
                "business_id": parts[6]
            })

    return rows


@app.route("/jobs/<framework>", methods=["POST"])
def start_job(framework):
    if framework not in ["spark", "hadoop"]:
        return jsonify({"error": "framework must be spark or hadoop"}), 400

    job_id = str(uuid.uuid4())[:8]
    review_file = request.args.get("review_file", "restaurant_reviews_1gb.json")
    top_n = int(request.args.get("top_n", 10))
    min_reviews = int(request.args.get("min_reviews", 10))
    reducers = int(request.args.get("reducers", 2))

    jobs[job_id] = {
        "job_id": job_id,
        "framework": framework,
        "status": "created",
        "elapsed_seconds": None,
        "stdout": "",
        "stderr": "",
        "max_memory_mb": None,
        "avg_cpu_percent": None,
        "review_file": review_file,
        "top_n": top_n,
        "min_reviews": min_reviews,
        "reducers": reducers,
    }

    run_job(job_id, framework, review_file, top_n, min_reviews, reducers)

    return jsonify({
        "job_id": job_id,
        "status": jobs[job_id]["status"],
        "review_file": review_file,
        "top_n": top_n,
        "min_reviews": min_reviews,
        "reducers": reducers
    })


@app.route("/jobs/<job_id>/status")
def job_status(job_id):
    return jsonify(jobs.get(job_id, {"error": "job not found"}))


@app.route("/jobs/<job_id>/results")
def job_results(job_id):
    job = jobs.get(job_id)

    if not job:
        return jsonify({"error": "job not found"}), 404

    if job["framework"] == "hadoop":
        top10 = parse_hadoop_results()
    else:
        top10 = []
        for line in job["stdout"].splitlines():
            if line.startswith("|") and "business_id" not in line and "+---" not in line:
                cols = [c.strip() for c in line.strip("|").split("|")]
                if len(cols) >= 6:
                   top10.append({
                       "rank": len(top10) + 1,
                       "business_id": cols[0],
                       "name": cols[1],
                       "city": cols[2],
                       "state": cols[3],
                       "avg_rating": float(cols[4]),
                       "num_reviews": int(cols[5])
                    })

    return jsonify({
        "job_id": job_id,
        "framework": job["framework"],
        "top_n": 10,
        "top10": top10
    })


@app.route("/jobs/<job_id>/stats")
def job_stats(job_id):
    job = jobs.get(job_id)

    if not job:
        return jsonify({"error": "job not found"}), 404

    return jsonify({
        "job_id": job_id,
        "framework": job["framework"],
        "elapsed_seconds": job["elapsed_seconds"],
        "max_memory_mb": job.get("max_memory_mb"),
        "avg_cpu_percent": job.get("avg_cpu_percent")
    })


@app.route("/jobs")
def list_jobs():
    return jsonify(list(jobs.values()))


@app.route("/compare")
def compare():
    completed = [j for j in jobs.values() if j["status"] == "completed"]
    out = {}

    for framework in ["spark", "hadoop"]:
        selected = [j for j in completed if j["framework"] == framework]

        times = [j["elapsed_seconds"] for j in selected if j.get("elapsed_seconds") is not None]
        memories = [j["max_memory_mb"] for j in selected if j.get("max_memory_mb") is not None]
        cpus = [j["avg_cpu_percent"] for j in selected if j.get("avg_cpu_percent") is not None]

        out[framework] = {
            "avg_time_sec": round(sum(times) / len(times), 2) if times else None,
            "avg_memory_mb": round(sum(memories) / len(memories), 2) if memories else None,
            "avg_cpu_percent": round(sum(cpus) / len(cpus), 2) if cpus else None
        }

    return jsonify(out)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
