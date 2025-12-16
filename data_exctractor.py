import pandas as pd
import glob
import json
import os

# Configuration
INPUT_DIR = "audio_output"
OUTPUT_FILE = "combined_metadata.csv"

# Required fields for the final dataset
REQUIRED_FIELDS = [
    "id", "title", "uploader", "artist", "tags",
    "duration_seconds", "upload_date", "view_count",
    "like_count", "year_uploaded", "tag_count"
]


def get_json_files(input_dir: str = INPUT_DIR) -> list:
    """
    Get all JSON files from the input directory.
    
    Args:
        input_dir: Directory containing JSON metadata files
        
    Returns:
        List of JSON file paths
        
    Raises:
        FileNotFoundError: If the input directory doesn't exist
    """
    if not os.path.exists(input_dir):
        raise FileNotFoundError(f"Input directory not found: {input_dir}")
    
    json_files = glob.glob(os.path.join(input_dir, "*.json"))
    if not json_files:
        raise FileNotFoundError(f"No JSON files found in {input_dir}")
    
    return json_files


def extract_metadata_from_file(file_path: str) -> dict:
    """
    Extract metadata from a single JSON file.
    
    Args:
        file_path: Path to the JSON file
        
    Returns:
        Dictionary containing the extracted metadata
        
    Raises:
        json.JSONDecodeError: If the JSON file is invalid
        KeyError: If required fields are missing
    """
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        
        # Ensure it's always a list of dicts
        items = data if isinstance(data, list) else [data]
        
        if not items:
            raise ValueError(f"No data found in {file_path}")
        
        # Extract the first item (assuming single video per file)
        item = items[0]
        
        # Extract required fields with defaults
        record = {
            "id": item.get("id"),
            "title": item.get("title"),
            "uploader": item.get("uploader"),
            "artist": item.get("artist"),
            "tags": item.get("tags", []),
            "duration_seconds": item.get("duration_seconds"),
            "upload_date": item.get("upload_date"),
            "view_count": item.get("view_count"),
            "like_count": item.get("like_count"),
            "year_uploaded": int(item["upload_date"][:4]) if item.get("upload_date") else None,
            "tag_count": len(item.get("tags", [])),
        }
        
        return record
        
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in {file_path}: {e}")
    except Exception as e:
        raise Exception(f"Error processing {file_path}: {e}")


def combine_metadata(json_files: list) -> pd.DataFrame:
    """
    Combine metadata from multiple JSON files into a DataFrame.
    
    Args:
        json_files: List of JSON file paths
        
    Returns:
        DataFrame containing all metadata
    """
    records = []
    successful_files = 0
    failed_files = 0
    
    for file_path in json_files:
        try:
            record = extract_metadata_from_file(file_path)
            records.append(record)
            successful_files += 1
        except Exception as e:
            print(f"⚠️  Skipping {file_path}: {e}")
            failed_files += 1
    
    if not records:
        raise ValueError("No valid metadata records found")
    
    df = pd.DataFrame(records)
    
    print(f"Metadata extraction completed:")
    print(f"  - Successful files: {successful_files}")
    print(f"  - Failed files: {failed_files}")
    print(f"  - Total records: {len(records)}")
    
    return df


def save_metadata_to_csv(df: pd.DataFrame, output_file: str = OUTPUT_FILE):
    """
    Save the combined metadata to a CSV file.
    
    Args:
        df: DataFrame containing the metadata
        output_file: Path to the output CSV file
    """
    try:
        df.to_csv(output_file, index=False)
        print(f"✅ Metadata saved to: {output_file}")
        print(f"  - Shape: {df.shape}")
        print(f"  - Columns: {list(df.columns)}")
    except Exception as e:
        raise Exception(f"Error saving CSV file: {e}")


def run_extraction():
    """
    Run the complete metadata extraction pipeline.
    
    Returns:
        DataFrame containing the combined metadata
    """
    print("=== Metadata Extraction Pipeline ===\n")
    
    try:
        # Get JSON files
        print("Scanning for JSON files...")
        json_files = get_json_files()
        print(f"Found {len(json_files)} JSON files\n")
        
        # Combine metadata
        print("Extracting metadata...")
        df = combine_metadata(json_files)
        print()
        
        # Save to CSV
        print("Saving to CSV...")
        save_metadata_to_csv(df)
        print()
        
        # Show sample data
        print("Sample data:")
        print(df.head())
        print()
        
        return df
        
    except Exception as e:
        print(f"❌ Extraction failed: {e}")
        return None


if __name__ == "__main__":
    run_extraction()
