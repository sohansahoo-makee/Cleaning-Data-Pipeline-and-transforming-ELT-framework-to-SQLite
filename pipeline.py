#Project 1: Cleaning CSV Pipeline

# Objectives:
# 1. Reads a raw CSV Files
# 2. Cleans and validates the data
# 3. Logs every step and issue behind
# 4. Saves a clean CSV into the processed folder
# 5. Saves a separate "rejected" CSV of rows that failed validation
 
import pandas as pd    #for data manipulation
import os              #for file/folder operations
import logging         #for writing logs
import re              # for email validation
from datetime import datetime  #for timestamping our log file

#Step 1: Configure logging

# Logging is used to track what the pipeline's functions are

def setup_logger(log_file):
    logging.basicConfig(
        level=logging.INFO,  # ← comma added
        format="%(asctime)s | %(levelname)s | %(message)s",  # ← fixed typo
        handlers=[
            logging.FileHandler(log_file),
            logging.StreamHandler()
        ]
    )

    logger = logging.getLogger("csv_pipeline")
    return logger

    #Step 2: Extract: Read the raw CSV

def extract(file_path:str, logger: logging.Logger) ->pd.DataFrame:

    #Reads the raw CSV file into a pandas DataFrame

    #Args: file_path: path to the raw CSV File
    #logger: our logger object


    logger.info(f"Extract: Reading file -> {file_path}")

    #Check if the file even exists before they read it

    if not os.path.exists(file_path):
        logger.error(f"File not found: {file_path}")
        raise FileNotFoundError (f"Input file not found: {file_path}")
    
    df = pd.read_csv("file_path")

    logger.info(f"Extract : Loaded {len(df)} rows and {len(df.columns)}columns")
    logger.info(f"Extract: Columns -> {list(df.columns)}")

    return df


#Step 3: Transform: Clean and validate the data

"Transform is the T in ETL"
#Split it into multiple small functions

def is_valid_email(email):

#Check if the mail is validated using a regex pattern

    pattern = r'^[\w\.-]+@[\w\.-]+\.\w{2,4}$'
    return bool(re.match(pattern, str(email)))

def clean_text_columns(df: pd.DataFrame, logger: logging.Logger) -> pd.DataFrame:

    #Fixes inconsistent text formatting:
    #Strips extra whitespace
    #Converts names to lowercase and emails to uppercase

    logger.info("Transform: Cleaning text columns (whitespace, casting)...")

    #Strips whitespace from all string columns
    df['name'] = df['name'].str.strip()
    df['email'] = df['email'].str.strip()
    df['country'] = df['country'].str.strip()

    #Standardize casing
    df['name'] = df['name'].str.title()
    df['email'] = df['email'].str.lower()
    df['country'] = df['country'].str.title()

    return df
    
def remove_duplicates(df, logger):  #Used to remove identical rows
    before = len(df)
    df = df.drop_duplicates()
    after = len(df)

    removed = before - after

    if removed > 0:
        logger.warning(f"TRANSFORM: Removed {removed} duplicate row(s)")
    else:
        logger.info("TRANSFORM: No duplicates found")

    return df


def validate_and_split(df:pd.DataFrame, logger: logging.Logger):


    logger.info("TRANSFORM: Validating rows against buisness rules...")

    rejected_rows = [] #list to collect bad rows
    valid_rows = []  #list to collect good rows

    for index, row in df.iterrows():
        reason = []  # collect ALL reasons a row fails (there might be more than one)
 
        # Rule 1: Name must not be empty
        if pd.isna(row['name']) or str(row['name']).strip() == '':
            reason.append("Missing name")

            #Rule 2: Email must be valid
            if pd.isna(row['email']) or not is_valid_email(row['email']):
                reason.append("Invalid email")

                #Rule 3: Age must be between 18 to 120
                if pd.isna(row['age']):
                    reason.append("Missing age:")
                elif not (18 <= row['age'] <= 120):
                    reason.append(f"Invalid age ({row['age']})")

                    #Rule 4 & 5: purchase_amount must exist and be non-negative

                    if pd.isna(row['purchase_amount']):
                        reason.append("Missing purchase amount")

                    elif row['purchase_amount'] < 0:
                        reason.append(f"Negative purchase_amount ({row['Purchase amount']})")

                        #If any rule failed reject with reason

                        if reason:
                            row_dict = row.to_dict()
                            row_dict['rejection_reason'] = ";".join(reason)
                            rejected_rows.append(row_dict)

                            logger.warning(f"TRANSFORM: Row {index} REJECTED — {row_dict['rejection_reason']}")
        else:
            valid_rows.append(row.to_dict())

            valid_df = pd.DataFrame(valid_rows)
            rejected_df = pd.DataFrame(rejected_rows)

            logger.info(f"Transform: {len(valid_df)} rows passed validation")
            logger.info(f"TRANSFORM:{len(rejected_df)} rows rejected")

            return valid_df, rejected_df
        
        def transform(df:pd.DataFrame, logger: logging.Logger):

            # This is the main T in ETL

            logger.info("--- Starting TRANSFORM phase ---")

            df = clean_text_columns(df, logger)
            df = remove_duplicates(df, logger)
            valid_df, rejected_df = validate_and_split(df, logger)

            logger.info("--- TRANSFORM phase complete ---")

            def transform(df, logger):
    # Example transformation logic
    
    # Split into valid & rejected (example condition)
                valid_df = df[df['email'].notna()]
    rejected_df = df[df['email'].isna()]

    logger.info(f"Transform: {len(valid_df)} valid rows")
    logger.info(f"Transform: {len(rejected_df)} rejected rows")
    return valid_df, rejected_df


# Step 4: LOAD - Save the results, "Load is the new in ETL"


def load(valid_df: pd.DataFrame, rejected_df: pd.DataFrame, output_dir: str, logger: logging.Logger):

    #Saves the cleaned data and rejected data to CSV Files


    logger.info("--- Starting Load Phase---")

    #Create output directory if it doesn't exist
    os.makedirs(output_dir, exist_ok = True)

    #Save clean data
    clean_path = os.path.join(output_dir, "customers.rejected_csv")
    rejected_df.to_csv(clean_path, index = False)
    logger.info(f"Load: Rejection data saved -> {clean_path}({len(rejected_df)}) rows")
    logger.info("--- Load Phase Complete---")


    #Step 5: Pipeline summary: Print a clean summary at the end

    def print_summary(raw_df: pd.DataFrame, valid_df: pd.DataFrame, rejected_df: pd.DataFrame, logger: logging.Logger):

        #Prints a clean summary of pipeline run

        total = len(raw_df)
        duplicates_removed = total - (len(valid_df) + len(rejected_df))

        logger.info("="* 50)
        logger.info("Pipeline summary")
        logger.info("="*50)
        logger.info(f"Total rows ingested : {total}")
        logger.info(f"Duplicates removed : {duplicates_removed}")
        logger.info(f"Rows passed validation:  {len(valid_df)}")
        logger.info(f"Rows rejected : {len(rejected_df)}")
        logger.info(f" Pass Rate :  {len(valid_df)/ total* 100:.1f}%")

        logger.info("=" * 50)

        #Step 6: Main - Wire everything together


        def run_pipeline():

            #Using relative paths so the script works from any machine

            BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            RAW_FILE = os.path.join(BASE_DIR, "data", "raw", "customers_raw.csv")
            OUTPUT_DIR = os.path.join(BASE_DIR , "data", "processed")
            LOG_DIR = os.path.join(BASE_DIR, "logs")


            #--Setup--

            logger = setup_logger(LOG_DIR)
            logger.info("=================")
            logger.info("CSV Cleaning Pipeline started")
            logger.info("=================")

            #---RUN ETL------

            try:
                #E- Extract
                raw_df = extract(RAW_FILE, logger)
                
                #T- Transform
                valid_df, rejected_df = transform(raw_df, logger)

                #L- Load
                load(valid_df, rejected_df, OUTPUT_DIR, logger)

                #Summary
                print_summary(raw_df, valid_df, rejected_df,logger)

                logger.info("Pipeline completed successfully")

            except Exception as e:

                logger.error(f"Pipeline failed: {e}")

                raise  #re-raise so we can get full traceback

            #This block only runs if u execute this file directly

            if __name__ == "main":
                run_pipeline()
            










