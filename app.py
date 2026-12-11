import time
import socket
from collections import defaultdict

from pyspark.sql import SparkSession


def process_partition(partition_id, rows):
    """Process one partition on a worker."""

    hostname = socket.gethostname()

    count = 0
    total = 0

    for row in rows:
        value = row[0]
        count += 1
        total += value

    yield (
        partition_id,
        hostname,
        count,
        total
    )


def main():

    spark = (
        SparkSession.builder
        .appName("TwoComputerSparkProject")
        .getOrCreate()
    )

    sc = spark.sparkContext

    print("================================")
    print("SPARK DISTRIBUTED PROJECT")
    print("================================")

    print("Master:", sc.master)
    print("Application ID:", sc.applicationId)

    # Generate 10 million records across 16 partitions
    df = spark.range(
        start=1,
        end=10_000_001,
        numPartitions=16
    )

    rdd = df.rdd

    print("\nStarting distributed processing...")

    start_time = time.perf_counter()

    # Process each partition
    results = (
        rdd.mapPartitionsWithIndex(process_partition)
        .collect()
    )

    end_time = time.perf_counter()

    # Display partition results
    print("\n========== PARTITION RESULTS ==========")

    for partition_id, hostname, count, total in sorted(results):

        print(
            f"Partition: {partition_id:02d} | "
            f"Computer: {hostname} | "
            f"Records: {count:,} | "
            f"Sum: {total:,}"
        )

    # Group results by computer
    workers = defaultdict(
        lambda: {
            "partitions": 0,
            "records": 0,
            "sum": 0
        }
    )

    for partition_id, hostname, count, total in results:

        workers[hostname]["partitions"] += 1
        workers[hostname]["records"] += count
        workers[hostname]["sum"] += total

    print("\n========== WORKER SUMMARY ==========")

    for hostname, stats in workers.items():

        print(f"\nComputer: {hostname}")
        print("Partitions:", stats["partitions"])
        print("Records:", f'{stats["records"]:,}')
        print("Partial sum:", f'{stats["sum"]:,}')

    # Calculate final result
    total_records = sum(item[2] for item in results)
    final_sum = sum(item[3] for item in results)

    print("\n========== FINAL RESULT ==========")

    print("Total records:", f"{total_records:,}")
    print("Final sum:", f"{final_sum:,}")

    print(
        "Execution time:",
        round(end_time - start_time, 3),
        "seconds"
    )

    spark.stop()


if __name__ == "__main__":
    main()
