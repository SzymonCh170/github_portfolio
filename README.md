This is a real time analytics project aimed at credit card fraud detection. All the data is artificially generated with inserted noise to break complete randomness of data.
Data with labels is used to train the artificial neural network. Kafka streams the transaction data, Spark then handles the data and sends it to the flask app in batches
where the model is applied, making sparke the stream processor and flask app the host of the fraud detection model. The incoming data and analysis is visualized through 
a dashboard - where one can see the histogram of transactio0n value, proportion of frauds and the ratio of fraud to non-fraud over time. Additionally the dashboard displays 
the characteristics of the last fraudulent transaction.

What is to be fixed/added:
- due to a long timeframe at which the project was created there is a language inconsistency (some polish some english - which will be fixed in the near future)
- kafka topic (the current repository does not contain the bash code to initiate kafka) 
