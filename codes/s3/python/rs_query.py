import subprocess
import sys
subprocess.check_call([sys.executable, "-m", "pip", "install", 
                       "boto3>=1.26.0", "--quiet"])

import boto3
import time
import traceback

def get_args():
    args = {}
    argv = sys.argv[1:]
    i = 0
    while i < len(argv):
        if argv[i].startswith('--') and i + 1 < len(argv):
            key = argv[i][2:]
            args[key] = argv[i + 1]
            i += 2
        else:
            i += 1
    return args

def execute_redshift_query(database, workgroup, sql_text):
    client = boto3.client('redshift-data')
    print(f"Executing on workgroup: {workgroup}")

    response = client.execute_statement(
        Database=database,
        WorkgroupName=workgroup,
        Sql=sql_text.strip()
        # No SecretArn - uses the Glue job's IAM role directly
    )

    query_id = response['Id']
    print(f"Query ID: {query_id}")

    while True:
        desc = client.describe_statement(Id=query_id)
        status = desc['Status']
        if status == 'FINISHED':
            print("Query executed successfully")
            break
        elif status in ['FAILED', 'ABORTED']:
            raise Exception(f"Redshift Query Failed: {desc.get('Error', 'Unknown error')}")
        time.sleep(3)
        
def main():
    print("=== Glue Job Started ===")
    print(f"boto3 version: {boto3.__version__}")

    args = get_args()
    print(f"Parsed args (keys): {list(args.keys())}")

    # secret_arn no longer needed
    expected_params = ['db', 'bucket', 'file', 'workgroup']
    missing = [p for p in expected_params if p not in args]

    if missing:
        print(f"FATAL: Missing parameters: {missing}")
        sys.exit(1)

    db        = args['db']
    bucket    = args['bucket']
    file_key  = args['file']
    workgroup = args['workgroup']

    print(f"S3 Path: s3://{bucket}/{file_key}")
    print(f"Target DB: {db} on workgroup: {workgroup}")

    try:
        s3 = boto3.client('s3')
        response = s3.get_object(Bucket=bucket, Key=file_key)
        sql_content = response['Body'].read().decode('utf-8')

        statements = [s.strip() for s in sql_content.split(';') if s.strip()]
        print(f"Found {len(statements)} SQL statement(s)")

        for i, stmt in enumerate(statements, 1):
            print(f"[{i}/{len(statements)}] Executing: {stmt[:120]}...")
            execute_redshift_query(db, workgroup, stmt)

        print("Pipeline Step Completed Successfully!")

    except Exception as e:
        print("Runtime Error:")
        print(traceback.format_exc())
        raise

if __name__ == "__main__":
    main()