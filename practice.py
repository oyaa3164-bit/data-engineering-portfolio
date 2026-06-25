import pandas as pd
data = {
    "name": ["Alice", "Bob", "Charlie", "Diana"],
    "age": [25, 30, 35, 28],
    "salary": [50000, 60000, 70000, 55000],
    "department": ["HR", "Engineering", "Marketing", "Marketing"]
}
df = pd.DataFrame(data)
print(df)