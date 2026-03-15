from pydantic import BaseModel, Field
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, LongType, StringType


class HeartDiseaseSchema(BaseModel):
    age: int = Field(..., description="Patient Age in years")
    sex: int = Field(..., description="Gender (Male: 1, Female: 0)")
    cp: int = Field(..., description="Chest pain type (0-3)")
    trestbps: float = Field(..., description="Resting blood pressure in mm/HG")
    chol: float = Field(..., description="Serum cholesterol in mg/dl")
    fbs: int = Field(..., description="Fasting blood sugar > 120 mg/dl (1=True, 0=False)")
    restecg: int = Field(..., description="Resting electrocardiogram results")
    thalach: float = Field(..., description="Maximum heart rate achieved")
    exang: int = Field(..., description="Exercise induced angina (1=Yes, 0=No)")
    oldpeak: float = Field(..., description="ST depression induced by exercise relative to rest")
    slope: int = Field(..., description="Slope of the peak exercise ST segment")
    ca: int = Field(..., description="Number of major vessels (0-3/4)")
    thal: int = Field(..., description="Thalassemia blood disorder status")
    target: int | None = Field(None, description="Heart disease presence (1=Yes, 0=No)")
    
    class Config:
        populate_by_name = True
        

HEART_DISEASE_SPARK_SCHEMA = StructType() \
    .add("age", IntegerType(), True) \
    .add("sex", IntegerType(), True) \
    .add("cp", IntegerType(), True) \
    .add("trestbps", DoubleType(), True) \
    .add("chol", DoubleType(), True) \
    .add("fbs", IntegerType(), True) \
    .add("restecg", IntegerType(), True) \
    .add("thalach", DoubleType(), True) \
    .add("exang", IntegerType(), True) \
    .add("oldpeak", DoubleType(), True) \
    .add("slope", IntegerType(), True) \
    .add("ca", IntegerType(), True) \
    .add("thal", IntegerType(), True) \
    .add("target", IntegerType(), True)