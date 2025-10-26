from pyspark.sql.functions import col, length

def drop_rows_with_nulls(df, not_null_columns):
    """
    Drops rows from the DataFrame where any of the specified columns contain NULLs.

    Args:
        df (DataFrame): Input DataFrame.
        not_null_columns (list): Columns that should not be null.

    Returns:
        DataFrame: Cleaned DataFrame with null-containing rows removed.
        int: Number of rows dropped.
    """
    initial_count = df.count()
    print(f"Initial row count: {initial_count}")

    for column in not_null_columns:
        null_count = df.filter(col(column).isNull()).count()
        print(f"Nulls in column '{column}': {null_count}")
        df.select(column).show(5, truncate=False)  # Show sample values for debugging

        # Drop rows with null in this column
        df = df.filter(col(column).isNotNull())

    final_count = df.count()
    print(f"Final row count: {final_count}")
    print(f"Rows dropped: {initial_count - final_count}")

    return df, (initial_count - final_count)


def drop_rows_exceeding_length(df, length_config):
    """
    Drops rows where any column's value length is NOT equal to the expected length.
    
    Args:
        df (DataFrame): Input DataFrame.
        length_config (dict): Dictionary of {column_name: expected_length}
    
    Returns:
        DataFrame: Cleaned DataFrame.
        int: Number of rows dropped.
    """
    initial_count = df.count()
    print(f"Initial row count: {initial_count}")

    for column, expected_len in length_config.items():
        print(f"Checking column: {column}, Expected length: {expected_len}")
        df.select(column).show(5, truncate=False)

        invalid_rows = df.filter(length(col(column)) != int(expected_len))
        invalid_count = invalid_rows.count()
        print(f"Invalid rows for {column} (length != {expected_len}): {invalid_count}")

        # Keep only rows with exact length
        df = df.filter(length(col(column)) == int(expected_len))

    final_count = df.count()
    print(f"Final row count: {final_count}")
    print(f"Rows dropped: {initial_count - final_count}")

    return df, (initial_count - final_count)