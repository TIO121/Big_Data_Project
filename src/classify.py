"""OPTIONAL: reproduce document-category classification described in the report.

Uses first record tag as a single label, TF-IDF + logistic regression, and
an identical deterministic 80/20 train/test split. Results are not directly
comparable to the report's tuned models unless the same settings are used.
"""
import argparse
import csv
import json
import time
from pathlib import Path


def read_rows(path, limit):
    records=[]
    with open(path,encoding='utf-8') as file:
        for line in file:
            if len(records)>=limit:
                break
            d=json.loads(line)
            if d['text'] and d['category']!='unknown':
                records.append(d)
    return records


def sklearn_test(rows):
    from sklearn.model_selection import train_test_split
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.metrics import accuracy_score
    indexes=list(range(len(rows)))
    train_idx,test_idx=train_test_split(indexes,test_size=0.2,random_state=42)
    model=Pipeline([('tfidf',TfidfVectorizer(max_features=20000,min_df=2)),
                    ('logreg',LogisticRegression(max_iter=150))])
    t=time.perf_counter()
    model.fit([rows[i]['text'] for i in train_idx],[rows[i]['category'] for i in train_idx])
    seconds=time.perf_counter()-t
    actual=[rows[i]['category'] for i in test_idx]
    predicted=model.predict([rows[i]['text'] for i in test_idx])
    return seconds,accuracy_score(actual,predicted)


def spark_test(rows, threads):
    from pyspark.sql import SparkSession
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import Tokenizer, HashingTF, IDF, StringIndexer
    from pyspark.ml.classification import LogisticRegression
    spark=SparkSession.builder.master(f'local[{threads}]').appName('PrivasisClassifier').getOrCreate()
    try:
        # Use the same split indices as scikit-learn, not separate Spark randomSplit.
        from sklearn.model_selection import train_test_split
        train_idx,test_idx=train_test_split(list(range(len(rows))),test_size=0.2,random_state=42)
        train=spark.createDataFrame([(rows[i]['text'],rows[i]['category']) for i in train_idx],['text','category'])
        test=spark.createDataFrame([(rows[i]['text'],rows[i]['category']) for i in test_idx],['text','category'])
        labeler=StringIndexer(inputCol='category',outputCol='label',handleInvalid='keep').fit(train)
        tokenizer=Tokenizer(inputCol='text',outputCol='tokens')
        hashing=HashingTF(inputCol='tokens',outputCol='rawFeatures',numFeatures=1<<16)
        idf=IDF(inputCol='rawFeatures',outputCol='features')
        clf=LogisticRegression(featuresCol='features',labelCol='label',maxIter=30)
        pipeline=Pipeline(stages=[labeler,tokenizer,hashing,idf,clf])
        start=time.perf_counter()
        fitted=pipeline.fit(train)
        training_s=time.perf_counter()-start
        pred=fitted.transform(test)
        correct=pred.filter(pred.prediction==pred.label).count()
        total=pred.count()
        return training_s,correct/total
    finally:
        spark.stop()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input',default='data/prepared/privasis_10000.jsonl')
    p.add_argument('--rows',type=int,default=10000)
    p.add_argument('--threads',type=int,default=4)
    p.add_argument('--engine',choices=['sklearn','spark','both'],default='sklearn')
    a=p.parse_args()
    if a.rows < 20:
        p.error('Use at least 20 records')
    rows=read_rows(a.input,a.rows)
    if len(set(x['category'] for x in rows))<2:
        raise ValueError('Need at least two document categories')
    out=Path('results/classification.csv')
    out.parent.mkdir(exist_ok=True)
    for engine in (['sklearn','spark'] if a.engine=='both' else [a.engine]):
        t,acc=sklearn_test(rows) if engine=='sklearn' else spark_test(rows,a.threads)
        header=not out.exists()
        with out.open('a',newline='') as f:
            w=csv.writer(f)
            if header: w.writerow(['engine','records','train_seconds','accuracy','note'])
            w.writerow([engine,len(rows),round(t,4),round(acc,6),'default untuned models; different feature implementations'])
        print(f'{engine}: {t:.2f}s; accuracy={acc:.4f}')

if __name__=='__main__':
    main()
