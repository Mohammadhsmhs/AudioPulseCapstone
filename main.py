import downloader as dl
import data_exctractor as de
import data_analysis as da

def run_pipeline():
    """
    Run the complete AudioPulse pipeline:
    1. Download audio and metadata (serial & parallel)
    2. Extract and combine metadata into CSV
    3. Run analysis with Pandas and Spark
    """
    print("🚀 Starting AudioPulse Pipeline...\n")
    
    try:
        # Step 1: Download audio and metadata (serial & parallel)
        print("=== Step 1: Download Pipeline ===")
        download_results = dl.run_download()
        print()
        
        # Step 2: Extract and combine metadata into CSV
        print("=== Step 2: Metadata Extraction ===")
        metadata_df = de.run_extraction()
        if metadata_df is None:
            raise Exception("Metadata extraction failed")
        print()
        
        # Step 3: Run analysis
        print("=== Step 3: Data Analysis ===")
        da.run_analysis()
        print()
        
        print("✅ Pipeline completed successfully!")
        print(f"📊 Processed {download_results.get('urls_processed', 0)} URLs")
        print(f"📄 Generated metadata for {len(metadata_df)} videos")
        
    except Exception as e:
        print(f"❌ Pipeline failed: {e}")
        return False
    
    return True


if __name__ == "__main__":
    run_pipeline()
    
