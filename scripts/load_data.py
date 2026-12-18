import os
import sys

from manacore.loader.source_reader import read_all_csvs_from_zips, save_dataframes_to_csv
from manacore.loader.validation import DataValidationError


def report_validation_error(err: DataValidationError):
    """Print the report without a traceback; on GitHub also show it on the run page."""
    print(err, file=sys.stderr)
    if os.environ.get("GITHUB_ACTIONS"):
        first_line = str(err).splitlines()[0]
        print(f"::error title=Data validation failed::{first_line} See the job summary for the list.")
        summary = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary:
            with open(summary, "a", encoding="utf-8") as f:
                f.write(f"## Data validation failed\n\n```\n{err}\n```\n")


def main():
    try:
        drafted_df, matches_df = read_all_csvs_from_zips()
    except DataValidationError as err:
        report_validation_error(err)
        sys.exit(1)
    save_dataframes_to_csv(drafted_df, matches_df)


if __name__ == "__main__":
    main()
