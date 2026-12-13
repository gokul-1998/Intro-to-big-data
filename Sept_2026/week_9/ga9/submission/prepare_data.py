"""Generate deterministic tabular multi-class training and test CSV datasets.

Produces:
- data/train.csv (1,500 labeled rows)
- data/test_sample.csv (10 unlabeled rows for GCF + Dataproc inference)
- data/test_sample_expected.csv (10 rows with ground-truth labels for verification)
"""

import csv
import os
import random


FEATURE_COLS = ["f0", "f1", "f2", "f3", "cat_0", "cat_1"]


def assign_label(f0: float, f1: float, f2: float, f3: float, cat_0: int, cat_1: int) -> str:
    """Assign a multi-class label with clear decision boundaries."""
    score = 1.4 * f0 - 1.1 * f1 + 0.8 * f2 + 0.5 * f3 + (1.5 if cat_0 == 2 else -0.5 * cat_0)
    if cat_1 == 0 and score > 2.2:
        return "class_A"
    if score > 0.4:
        return "class_B"
    return "class_C"


def generate_row(rng: random.Random) -> tuple[list, str]:
    """Generate one synthetic sample row and its label."""
    f0 = round(rng.uniform(-2.0, 4.0), 4)
    f1 = round(rng.uniform(-2.0, 3.0), 4)
    f2 = round(rng.uniform(-1.5, 3.5), 4)
    f3 = round(rng.uniform(0.0, 5.0), 4)
    cat_0 = rng.randint(0, 2)
    cat_1 = rng.randint(0, 2)
    label = assign_label(f0, f1, f2, f3, cat_0, cat_1)
    return [f0, f1, f2, f3, cat_0, cat_1], label


def main() -> None:
    rng = random.Random(42)
    out_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
    os.makedirs(out_dir, exist_ok=True)

    train_path = os.path.join(out_dir, "train.csv")
    test_path = os.path.join(out_dir, "test_sample.csv")
    expected_path = os.path.join(out_dir, "test_sample_expected.csv")

    with open(train_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["row_id", *FEATURE_COLS, "label"])
        for i in range(1, 1501):
            feats, label = generate_row(rng)
            writer.writerow([i, *feats, label])

    with (
        open(test_path, "w", newline="", encoding="utf-8") as f_test,
        open(expected_path, "w", newline="", encoding="utf-8") as f_exp,
    ):
        test_writer = csv.writer(f_test)
        exp_writer = csv.writer(f_exp)
        test_writer.writerow(["row_id", *FEATURE_COLS])
        exp_writer.writerow(["row_id", *FEATURE_COLS, "expected_label"])
        for i in range(1, 11):
            feats, label = generate_row(rng)
            test_writer.writerow([i, *feats])
            exp_writer.writerow([i, *feats, label])

    print(f"Created {train_path} (1500 rows)")
    print(f"Created {test_path} (10 rows)")
    print(f"Created {expected_path} (10 rows)")


if __name__ == "__main__":
    main()
