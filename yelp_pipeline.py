import json
from collections import defaultdict
import random

BUSINESS_FILE = "yelp_academic_dataset_business.json"
REVIEW_FILE = "yelp_academic_dataset_review.json"

RESTAURANT_BUSINESS_FILE = "restaurant_business.json"
RESTAURANT_REVIEWS_FILE = "restaurant_reviews.json"
FINAL_REVIEWS_FILE = "restaurant_reviews_1gb.json"

MAX_REVIEWS_PER_BUSINESS = 300
GLOBAL_KEEP_PROB = 0.4


def get_restaurant_ids():
    restaurant_ids = set()

    with open(BUSINESS_FILE, "r", encoding="utf-8") as f:
        for line in f:
            obj = json.loads(line)

            categories = obj.get("categories")
            if categories and "Restaurants" in categories:
                restaurant_ids.add(obj["business_id"])

    print(f"[STEP 1] Restaurants found: {len(restaurant_ids)}")
    return restaurant_ids


def filter_businesses(restaurant_ids):
    with (
        open(BUSINESS_FILE, "r", encoding="utf-8") as infile,
        open(RESTAURANT_BUSINESS_FILE, "w", encoding="utf-8") as outfile,
    ):
        for line in infile:
            obj = json.loads(line)
            if obj["business_id"] in restaurant_ids:
                outfile.write(line)

    print("[STEP 2] Businesses filtered")


def filter_reviews(restaurant_ids):
    kept = 0
    total = 0

    with (
        open(REVIEW_FILE, "r", encoding="utf-8") as infile,
        open(RESTAURANT_REVIEWS_FILE, "w", encoding="utf-8") as outfile,
    ):
        for line in infile:
            total += 1
            obj = json.loads(line)

            if obj["business_id"] in restaurant_ids:
                outfile.write(line)
                kept += 1

            if total % 200000 == 0:
                print(f"[STEP 3] Processed {total}, kept {kept}")

    print("[STEP 3] Review filtering done")


def reduce_dataset():
    counts = defaultdict(int)

    total = 0
    kept = 0

    with open(RESTAURANT_REVIEWS_FILE, "r", encoding="utf-8") as infile, \
     open(FINAL_REVIEWS_FILE, "w", encoding="utf-8") as outfile:

        for line in infile:
            total += 1
            obj = json.loads(line)
            b_id = obj["business_id"]

            # enforce cap FIRST
            if counts[b_id] >= MAX_REVIEWS_PER_BUSINESS:
                continue

            # then sampling
            if random.random() < GLOBAL_KEEP_PROB:
                outfile.write(line)
                kept += 1

            # IMPORTANT: always increment cap tracking
            counts[b_id] += 1

            if total % 200000 == 0:
                print(f"[STEP 4] Processed {total}, kept {kept}")

    print("[STEP 4] DONE")
    print(f"Final size reduction ratio: {kept / total:.4f}")

if __name__ == "__main__":
    #ids = get_restaurant_ids()
    #filter_businesses(ids)
    #filter_reviews(ids)
    reduce_dataset()
