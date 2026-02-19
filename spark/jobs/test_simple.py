# Test simple sans Spark
print("Hello from Python dans Spark!")
with open('/opt/spark/jobs/test_output.txt', 'w') as f:
    f.write("Test réussi!")
