import pandas as pd
from datetime import datetime, timedelta
from db_utils import read_events, insert_daily_summary, get_connection

def compute_daily_analytics():

    yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
    
    print(f"Computing analytics for date: {yesterday}")
    
    df = read_events(date_from=yesterday)
    
    if df.empty:
        print("No data available for analytics")
        return
    
    print(f"Total records to analyze: {len(df)}")
    
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df['date'] = df['timestamp'].dt.date
    
    grouped = df.groupby(['date', 'location'])
    
    summary = grouped.agg({
        'temperature': ['mean', 'min', 'max'],
        'humidity': 'mean',
        'wind_speed': 'mean',
        'precipitation': 'sum',
        'id': 'count'  
    }).reset_index()
    
    summary.columns = [
        'date', 'location', 
        'avg_temperature', 'min_temperature', 'max_temperature',
        'avg_humidity', 'avg_wind_speed', 'total_precipitation', 
        'record_count'
    ]
    
    summary['avg_temperature'] = summary['avg_temperature'].round(2)
    summary['min_temperature'] = summary['min_temperature'].round(2)
    summary['max_temperature'] = summary['max_temperature'].round(2)
    summary['avg_humidity'] = summary['avg_humidity'].round(2)
    summary['avg_wind_speed'] = summary['avg_wind_speed'].round(2)
    summary['total_precipitation'] = summary['total_precipitation'].round(4)
    
    summary['date'] = summary['date'].astype(str)
    
    print("\nDaily Summary Statistics:")
    print(summary.to_string(index=False))
    
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("DELETE FROM daily_summary WHERE date = ?", (yesterday,))
    conn.commit()
    conn.close()
    
    insert_daily_summary(summary)
    
    print("\n=== Additional Insights ===")
    
    overall_stats = df.agg({
        'temperature': ['mean', 'std'],
        'humidity': ['mean', 'std'],
        'wind_speed': ['mean', 'max'],
        'precipitation': 'sum'
    })
    
    print("\nOverall Statistics:")
    print(overall_stats)
    
    print("\nTemperature by Location:")
    location_temp = summary.groupby('location')['avg_temperature'].mean().sort_values(ascending=False)
    print(location_temp)
    
    return summary

if __name__ == "__main__":
    compute_daily_analytics()