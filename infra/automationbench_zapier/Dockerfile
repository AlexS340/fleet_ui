FROM registry.mlrnd.ru/docker-mlrnd/gc-cli/gc-cli-harbor@sha256:12a8836ca84d3180500721cee0a11e1c15e5e585a666942f763ed76233e93f7b
COPY zapier_agent.py zapier_rollout.py /opt/fleet-zapier/
RUN /root/.local/share/uv/tools/harbor/bin/python -c "import site; from pathlib import Path; Path(site.getsitepackages()[0], 'fleet_zapier.pth').write_text('/opt/fleet-zapier\n')"
