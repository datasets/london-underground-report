<a className="gh-badge" href="https://datahub.io/core/london-underground-report"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

London underground performance report - this dataset was scraped from [LondonData](https://data.london.gov.uk/) website.

This is a frozen snapshot and is no longer updated: the London Datastore tube performance file (to 2019/20) has not been revised since 2020.

### Data

The data is given in two files key-trends, lost-customers-hours.
⚠️⚠️⚠️ Latest Official Updated Data had been 2020 dataset is no longer updated. ⚠️⚠️⚠️


### Preparation

You will need Python 3.6 or greater and dataflows library to run the script

To update the data run the process script locally:

```
# Install dataflows
pip install -r scripts/requirements.txt

# Run the script
python scripts/london_underground.py
```

### Licence

Open goverment licence

> You are encouraged to use and re-use the Information that is available under this licence freely and flexibly, with only a few conditions. Using Information under this licence Use of copyright and database right material expressly made available under this licence (the 'Information') indicates your acceptance of the terms and conditions below. The Licensor grants you a worldwide, royalty-free, perpetual, non-exclusive licence to use the Information subject to the conditions below. This licence does not affect your freedom under fair dealing or fair use or any other copyright or database right exceptions and limitations.

You may find further information [here](http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)
