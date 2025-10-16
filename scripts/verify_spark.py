import sys
print(sys.path)

# import os
# sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from delta.tables import DeltaTable
from src.spark_session import get_spark

def main():
    spark = get_spark("verify-spark-delta")
    print("Spark version:", spark.version)
    spark.range(5).show()
    spark.stop()

if __name__ == "__main__":
    main()
