# Política de Segurança — Comex Brasil Lakehouse

## Princípios Adotados neste Projeto

1. **Zero Credenciais no Código (Zero Secrets Policy)**
   - A API pública **ComexStat (MDIC)** não requer chave de autenticação.
   - O arquivo `databricks.yml` **não contém** host de workspace, tokens ou e-mails pessoais — a autenticação ocorre exclusivamente via perfil local da Databricks CLI (`~/.databrickscfg`, bloqueado no `.gitignore`).
   - Caso evoluções futuras integrem APIs autenticadas, o padrão obrigatório é **Databricks Secret Scopes** (`dbutils.secrets.get(scope=..., key=...)`), nunca literais no código.

2. **Isolamento de Artefatos Locais**
   - A pasta `local/` (contendo especificações internas e rascunhos) é bloqueada no `.gitignore` e verificada automaticamente na esteira de CI.

3. **Princípio do Menor Privilégio**
   - Integração GitHub ↔ Databricks via **Fine-Grained Personal Access Token** restrito exclusivamente ao repositório `projeto_pleno1` e permissão mínima `Contents: Read and write`.
   - Em ambientes produtivos, o deploy do bundle deve utilizar **Service Principal** dedicada com permissões restritas ao catálogo `comex_brasil`.

4. **Higiene de Dependências e Relatórios Offline**
   - Os 6 relatórios HTML em `reports/` são **100% autossuficientes** (sem carregamento de scripts/CDNs externos), mitigando riscos de supply-chain e XSS via terceiros.
   - Requisições HTTP em notebooks e scripts utilizam sempre `HTTPS`, timeout explícito e validação rigorosa de parâmetros de entrada contra injeção SQL/path traversal.

5. **Verificação Automatizada (CI/CD)**
   - Toda alteração em `dev` ou Pull Request para `main` passa por:
     - Análise estática de segurança (**Bandit** + regras `S` do **Ruff**);
     - Scanner automatizado anti-secrets e anti-vazamento de `local/`;
     - Validação estrutural do `databricks.yml`;
     - Execução completa da suíte de testes unitários (**Pytest**).

## Reportando Vulnerabilidades

Caso identifique qualquer risco de segurança neste repositório, abra uma issue privada ou contate o autor **Gilberto Carvalho** via GitHub (`@gilcarvalhosi`).
