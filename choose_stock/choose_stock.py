import yfinance as yf
import pandas as pd
import numpy as np
from tqdm import tqdm

def load_tickers(file_path):
    """Load stock tickers from a TXT file."""
    try:
        with open(file_path, 'r') as f:
            raw_codes = [line.strip().upper() for line in f.readlines()]
            
        # Clean invalid characters and normalize formatting.
        tickers = []
        for code in raw_codes:
            # Remove special characters that may appear in ticker codes.
            clean_code = code.replace('.', '-').split('^')[0].split('/')[0]
            # Filter empty values and placeholders.
            if len(clean_code) >= 2 and not clean_code.startswith('#'):
                tickers.append(clean_code)
        return list(set(tickers))  # Deduplicate.
    
    except FileNotFoundError:
        print(f"Error: file {file_path} not found")
        return []
    except Exception as e:
        print(f"Error while reading file: {str(e)}")
        return []

def main(txt_path='stock_codes.txt'):
    # Load stock tickers.
    print("Loading stock tickers...")
    raw_tickers = load_tickers(txt_path)
    if not raw_tickers:
        print("No valid stock tickers found. Please check the file contents.")
        return
    
    print(f"Loaded {len(raw_tickers)} valid stock tickers")

    # Download data in batches.
    batch_size = 200
    all_data = []
    
    print("\nStarting market data download...")
    for i in tqdm(range(0, len(raw_tickers), batch_size)):
        batch = raw_tickers[i:i+batch_size]
        try:
            data = yf.download(
                batch,
                period="1d",
                group_by='ticker',
                progress=False,
                timeout=15
            )
            
            # Extract valid data.
            for ticker in batch:
                try:
                    ticker_data = data[ticker].iloc[0]
                    all_data.append({
                        'Ticker': ticker,
                        'High': ticker_data['High'],
                        'Low': ticker_data['Low'],
                        'Volume': ticker_data['Volume'],
                        'Close': ticker_data['Close']
                    })
                except (KeyError, IndexError):
                    continue
        except Exception as e:
            print(f"\nBatch {i//batch_size} download failed: {str(e)}")
            continue

    # Create DataFrame.
    df = pd.DataFrame(all_data)
    
    # Initial filter: valid data plus volume requirement.
    df = df[df['Volume'] > 2_500_000].copy()
    if df.empty:
        print("\nWarning: no stocks met the volume requirement after filtering")
        return
    
    print(f"\nNumber of stocks that passed the initial filter: {len(df)}")

    # Calculate metrics.
    df['HL_Diff']  = df['High'] - df['Low']
    df['Turnover'] = df['Volume'] * df['Close']
    df['ratio']    = df['HL_Diff'] / df['Close']
    # Normalize metrics.
    metrics = ['HL_Diff', 'Volume', 'Turnover']
    for metric in metrics:
        min_val = df[metric].min()
        max_val = df[metric].max()
        # Handle all-equal values to avoid division by zero.
        if max_val == min_val:
            df[f'{metric}_Norm'] = 0.5
        else:
            df[f'{metric}_Norm'] = (df[metric] - min_val) / (max_val - min_val)

    # Calculate composite score.
    df['Score'] = (
        0.2  * df['HL_Diff_Norm'] +
        0.2 * df['Volume_Norm'] +
        0.3 * df['Turnover_Norm'] +
        0.3  * df['ratio']
    )

    # Get Top 20.
    top_20 = df.sort_values('Score', ascending=False).head(20)
    
    # Output results.
    print("\nFinal stock selection results:")
    print(top_20[['Ticker', 'Score', 'HL_Diff', 'Volume', 'Turnover', 'Close', 'ratio']]
          .reset_index(drop=True)
          .round(2))

if __name__ == "__main__":
    # Usage example: save ticker codes as stock_codes.txt or specify a path.
    main(txt_path='stock_list.txt')  # Change to the actual file path.