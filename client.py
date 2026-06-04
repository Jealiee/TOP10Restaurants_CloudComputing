import requests, time

BASE_URL = "http://localhost:5002"

def start_job(framework):
    resp = requests.post(f"{BASE_URL}/jobs/{framework}")
    data = resp.json()
    print(f"\nJob ID: {data['job_id']}")
    return data["job_id"]

def main():
    print("1. Run Spark")
    print("2. Run Hadoop")

    choice = input("Choice: ")

    if choice == "1":
        start_job("spark")

    elif choice == "2":
        start_job("hadoop")

if __name__ == "__main__":
    main()
