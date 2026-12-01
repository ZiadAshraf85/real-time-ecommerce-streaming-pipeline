# Clone and publish notes

This project is published at:

https://github.com/ZiadAshraf85/real-time-ecommerce-streaming-pipeline

## Clone the repository

```bash
git clone https://github.com/ZiadAshraf85/real-time-ecommerce-streaming-pipeline.git
cd real-time-ecommerce-streaming-pipeline
```

## Work with your own changes

Create a feature branch, make your changes, run the test suite, and push the branch:

```bash
git switch -c feature/your-change
python -m pytest -q
git add .
git commit -m "Describe your change"
git push -u origin feature/your-change
```

Open a pull request on GitHub when the branch is ready. Never commit `.env`, credentials, access tokens, or generated Delta data/checkpoints.
