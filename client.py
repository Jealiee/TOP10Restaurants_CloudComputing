import requests, time, sys

BASE_URL = "http://localhost:5000"  # άλλαξε σε VM IP όταν τρέχετε στο cluster

def start_job(framework):
    resp = requests.post(f"{BASE_URL}/jobs/{framework}")
    data = resp.json()
    print(f"\n✅ Job started! ID: {data['job_id']}")
    return data["job_id"]

def wait_for_job(job_id):
    print("⏳ Waiting for job to complete", end="", flush=True)
    while True:
        resp = requests.get(f"{BASE_URL}/jobs/{job_id}/status")
        status = resp.json()["status"]
        if status == "completed":
            print(" ✅ Done!")
            return True
        elif status == "failed":
            print(" ❌ Failed!")
            return False
        print(".", end="", flush=True)
        time.sleep(5)

def print_results(job_id):
    resp = requests.get(f"{BASE_URL}/jobs/{job_id}/results")
    data = resp.json()
    print(f"\n🏆 Top {data['top_n']} Restaurants ({data['framework'].upper()}):")
    print(f"{'#':<4} {'Name':<45} {'Avg Rating':<12} {'Reviews'}")
    print("-" * 70)
    for i, r in enumerate(data["top10"], 1):
        print(f"{i:<4} {r['name']:<45} {round(r['avg_rating'],2):<12} {r['num_reviews']}")

def print_stats(job_id):
    resp = requests.get(f"{BASE_URL}/jobs/{job_id}/stats")
    data = resp.json()
    print(f"\n📊 Stats:")
    print(f"   ⏱  Execution time : {data['elapsed_seconds']} seconds")
    print(f"   💾 Max memory     : {data['max_memory_mb']} MB")
    print(f"   ⚙  Avg CPU        : {data['avg_cpu_percent']} %")

def main():
    print("=== Yelp Analytics Client ===")
    print("1. Run Spark job")
    print("2. Run Hadoop job")
    print("3. Check job status")
    print("4. Get results")
    print("5. Get stats")
    print("6. List all jobs")
    print("7. Compare Spark vs Hadoop")

    choice = input("\nChoice: ").strip()

    if choice == "1":
        job_id = start_job("spark")
        if wait_for_job(job_id):
            print_results(job_id)
            print_stats(job_id)

    elif choice == "2":
        job_id = start_job("hadoop")
        if wait_for_job(job_id):
            print_results(job_id)
            print_stats(job_id)

    elif choice == "3":
        job_id = input("Job ID: ")
        resp = requests.get(f"{BASE_URL}/jobs/{job_id}/status")
        print(resp.json())

    elif choice == "4":
        job_id = input("Job ID: ")
        print_results(job_id)

    elif choice == "5":
        job_id = input("Job ID: ")
        print_stats(job_id)

    elif choice == "6":
        resp = requests.get(f"{BASE_URL}/jobs")
        for j in resp.json():
            print(f"  [{j['status']}] {j['job_id']} — {j['framework']}")


    elif choice == "7":
        resp = requests.get(f"{BASE_URL}/compare")
        data = resp.json()
        print("\n📊 Spark vs Hadoop Comparison:")
        for framework, stats in data.items():
            if stats:
                print(f"\n  {framework.upper()}:")
                print(f"    ⏱  Avg time   : {stats['avg_time_sec']} sec")
                print(f"    💾 Avg memory : {stats['avg_memory_mb']} MB")
                print(f"    ⚙  Avg CPU    : {stats['avg_cpu_percent']} %")       

if __name__ == "__main__":
    main()