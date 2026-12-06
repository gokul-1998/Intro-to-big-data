import csv, random
with open("input_data.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["id", "value", "category"])
    for i in range(1000):
        w.writerow([i, random.randint(1, 100), f"cat_{i%5}"])

