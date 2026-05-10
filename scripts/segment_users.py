import pandas as pd
import os
import glob

def segment_users():
    print("Starting User Segmentation...")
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
        print(f"No log files found in {raw_logs_dir}. Wait for stream_processor to dump logs.")
        return

    df_list = [pd.read_json(f, lines=True) for f in file_list]
    df = pd.concat(df_list, ignore_index=True)


    user_purchases = df[df['event_type'] == 'purchase']['user_id'].unique()
    
    segmentation = []
    for user in df['user_id'].unique():
        seg_type = "Buyer" if user in user_purchases else "Window Shopper"
        segmentation.append({"user_id": user, "segment": seg_type})
        
    seg_df = pd.DataFrame(segmentation)
    seg_file = os.path.join(reports_dir, "user_segmentation.csv")
    seg_df.to_csv(seg_file, index=False)
    print(f"User segmentation successfully saved to {seg_file}")

    views_df = df[df['event_type'] == 'view']
    top_5 = views_df['product_id'].value_counts().head(5)
    
    top5_file = os.path.join(reports_dir, "top_5_viewed_products.txt")
    with open(top5_file, "w") as f:
        f.write("--- Daily Top 5 Viewed Products ---\n")
        for product, count in top_5.items():
            f.write(f"Product: {product} | Views: {count}\n")
            
    print(f"Top 5 products report saved to {top5_file}")

if __name__ == "__main__":
    segment_users()
