import pandas as pd
import os
import glob

def conversion_analytics():
    print("Starting Conversion Analytics...")
    raw_logs_dir = "/opt/airflow/data/raw_logs"
    reports_dir = "/opt/airflow/data/reports"
    
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if not os.path.exists(raw_logs_dir):
        raw_logs_dir = os.path.join(base_dir, "data", "raw_logs")
        reports_dir = os.path.join(base_dir, "data", "reports")

    os.makedirs(reports_dir, exist_ok=True)

    json_pattern = os.path.join(raw_logs_dir, "*.json")
    file_list = glob.glob(json_pattern)
    
    if not file_list:
        print(f"No log files found in {raw_logs_dir}. Exiting.")
        return

    df_list = [pd.read_json(f, lines=True) for f in file_list]
    df = pd.concat(df_list, ignore_index=True)

    views = df[df['event_type'] == 'view'].groupby('category').size().rename('total_views')
    purchases = df[df['event_type'] == 'purchase'].groupby('category').size().rename('total_purchases')
    
    summary_df = pd.concat([views, purchases], axis=1).fillna(0)
    summary_df['conversion_rate_%'] = (summary_df['total_purchases'] / summary_df['total_views'] * 100).round(2)
    
    # Handle infinite or NaN if views are 0
    summary_df['conversion_rate_%'] = summary_df['conversion_rate_%'].fillna(0)
    
    report_file = os.path.join(reports_dir, "category_conversion_rates.csv")
    summary_df.to_csv(report_file)
    print(f"Conversion rates report saved to {report_file}")

if __name__ == "__main__":
    conversion_analytics()
