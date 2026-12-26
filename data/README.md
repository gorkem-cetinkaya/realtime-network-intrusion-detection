# NSL-KDD

`KDDTrain+.txt` and `KDDTest+.txt` are the full training and test sets of NSL-KDD, published by the Canadian Institute for Cybersecurity at the University of New Brunswick:
https://www.unb.ca/cic/datasets/nsl.html

The dataset may be redistributed in any form if it is cited together with this paper:

> M. Tavallaee, E. Bagheri, W. Lu, and A. Ghorbani, "A Detailed Analysis of the KDD CUP 99 Data Set," Second IEEE Symposium on Computational Intelligence for Security and Defense Applications (CISDA), 2009.

Every row has 41 features, then the label (`normal` or the type of attack) and a difficulty level. This project uses the label only to count, never as an input of the model.
