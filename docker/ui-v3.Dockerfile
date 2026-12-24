FROM lade-v3-ui:latest
RUN python -m pip uninstall -y PyMySQL SQLAlchemy && python -m pip check
WORKDIR /work/dashboard
CMD ["streamlit","run","v3.py","--server.address=0.0.0.0","--browser.gatherUsageStats=false"]
