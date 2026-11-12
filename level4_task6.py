from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = SparkSession.builder.appName("xyz").getOrCreate()

def extract_data():
    customers = spark.read.csv("customers.csv",header=True,inferSchema=True)
    orders = spark.read.csv("orders.csv",header=True,inferSchema=True)
    return orders,customers

def validate_data(orders,customers):
    duplicate_id = (
        orders.groupBy("order_id")
        .count()
        .filter(F.col("count") > 1)
    )

    duplicate_order_ids = [
        row["order_id"]
        for row in duplicate_id.select("order_id").collect()
    ]

    # 2. Find orders with unknown
    order_with_unknown_customers = orders.join(
        customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )

    unknown_ids = [
        row["customer_id"]
        for row in order_with_unknown_customers.select("customer_id").collect()
    ]

    # 3. Add rejection reasons
    order_with_reasons = orders.withColumn(
        "reasons",
        F.when(F.col("customer_id").isin(unknown_ids), "Customer_Invalid")
        .when(F.col("quantity") <= 0, "Invalid_Quantity")
        .when(F.col("price").isNull(), "Missing_Price")
        .when(F.col("order_id").isin(duplicate_order_ids), "Duplicate_Record")
        .otherwise("Valid")
    )

    # 4. Separate valid and rejected records
    valid_records = order_with_reasons.filter(
        F.col("reasons") == "Valid"
    )

    invalid_records = order_with_reasons.filter(
        F.col("reasons") != "Valid"
    )

    return valid_records, invalid_records

def transform_data(valid_records):
    transformed_records = valid_records.withColumn("revenue",F.col("price") * F.col("quantity"))
    return transformed_records

def generate_report(orders,valid_records,invalid_records,transformed_records):
    product_report = transformed_records.groupBy("product").agg(
        F.sum("revenue").alias("total_revenue")).orderBy(F.col('total_revenue').desc()

    )

    raw_count = orders.count()
    valid_count = valid_records.count()
    invalid_count = invalid_records.count()

    print("product revnue report")
    product_report.show()

    print("PIPELINE SUMMARY")
    print("raw count : ",raw_count)
    print("valid count : ",valid_count)
    print("invalid count : ",invalid_count)
def main():
    orders, customers = extract_data()

    valid_records, invalid_records = validate_data(orders, customers)
    transformed_records = transform_data(valid_records)

    generate_report(orders,valid_records,invalid_records,transformed_records)
if __name__ == "__main__":
    main()