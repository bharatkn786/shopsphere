
import sys

status = sys.argv[1]

if status == "FAILED":
    print("VALIDATION FAILED!")
    print("Invalid records were found.")
    raise RuntimeError("Data validation failed.")

elif status == "PASSED":
    print("VALIDATION PASSED!")
    print("All Silver checks passed. Ready for Gold processing.")

else:
    raise ValueError(f"Unknown validation status: {status}")
