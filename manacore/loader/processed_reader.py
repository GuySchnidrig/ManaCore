import os

import pandas as pd


def load_match_data(base_path: str) -> pd.DataFrame:
    matches_file = os.path.join(base_path, "matches.csv")
    if not os.path.exists(matches_file):
        raise FileNotFoundError(f"'matches.csv' not found in {base_path}")
    return pd.read_csv(matches_file)
