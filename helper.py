# This is just something extra to help with packaging the assignment :)
import os
from pathlib import Path


def remove_non_json_files(audio_output_dir="audio_output"):
    """
    Remove all files except JSON files in the specified audio output directory.
    
    Args:
        audio_output_dir (str): Path to the audio output directory. Defaults to "audio_output".
    """
    try:
        output_path = Path(audio_output_dir)
        
        if not output_path.exists():
            print(f"Directory '{audio_output_dir}' does not exist.")
            return
        
        # Get all files in the directory
        all_files = list(output_path.iterdir())
        
        # Remove non-JSON files
        removed_count = 0
        for file in all_files:
            if file.is_file() and not file.name.lower().endswith('.json'):
                file.unlink()
                removed_count += 1
        
        print(f"Removed {removed_count} non-JSON files from '{audio_output_dir}'")
        
    except Exception as e:
        print(f"Error: {e}")


if __name__ == "__main__":
    remove_non_json_files()
