from setuptools import find_packages, setup

setup(
    name="pharos-pharmacovigilance",
    version="1.0.0",
    description=(
        "PHAROS: Pharmacovigilance Autonomous Reasoning and Oversight System. "
        "A four-agent AI system built on Elastic Agent Builder for real-time "
        "drug safety signal detection."
    ),
    long_description=open("README.md", encoding="utf-8").read(),
    long_description_content_type="text/markdown",
    author="PHAROS Team",
    license="MIT",
    packages=find_packages(exclude=["tests*", "demo*"]),
    python_requires=">=3.11",
    install_requires=[
        "elasticsearch>=8.17.0",
        "fastapi>=0.115.6",
        "uvicorn[standard]>=0.34.0",
        "pydantic>=2.10.4",
        "pydantic-settings>=2.7.0",
        "openai>=1.59.3",
        "aiohttp>=3.11.11",
        "httpx>=0.28.1",
        "loguru>=0.7.3",
        "python-dotenv>=1.0.1",
        "jinja2>=3.1.5",
        "reportlab>=4.2.5",
        "tenacity>=9.0.0",
        "rich>=13.9.4",
        "typer>=0.15.1",
        "requests>=2.32.3",
        "slack-sdk>=3.34.0",
        "apscheduler>=3.10.4",
        "pandas>=2.2.3",
        "numpy>=2.2.1",
    ],
    extras_require={
        "dev": [
            "pytest>=8.3.4",
            "pytest-asyncio>=0.25.2",
            "pytest-cov>=6.0.0",
        ]
    },
    entry_points={
        "console_scripts": [
            "pharos-demo=demo.run_demo:app",
        ]
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Healthcare Industry",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3.11",
        "Topic :: Scientific/Engineering :: Medical Science Apps.",
        "Topic :: Scientific/Engineering :: Artificial Intelligence",
    ],
)
