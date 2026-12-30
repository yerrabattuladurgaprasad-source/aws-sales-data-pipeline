import boto3

glue = boto3.client('glue')

def lambda_handler(event, context):a
    response = glue.start_workflow_run(Name='sales-workflow')
    print(response)
    return {'statusCode': 200, 'body': 'Workflow started'}
