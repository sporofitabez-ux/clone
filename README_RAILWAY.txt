CLONECAT V10 — RAILWAY + TELEGRAM BOT

FICHEIROS
- railway_bot.py: bot que funciona como terminal remoto.
- clonecat_forum_comentarios_v10.py: motor de clonagem V10.
- requirements.txt: dependências Python.
- Dockerfile: instala Python e FFmpeg e inicia o bot.

CONFIGURAÇÃO RAILWAY
1. Cria um projeto Railway e faz deploy deste diretório como serviço.
2. Adiciona apenas a variável BOT_TOKEN com o token do teu bot.
3. Recomenda-se criar um Railway Volume e montá-lo em /data.
   O volume preserva owner.json, resume_forum.json, logs e ficheiros temporários.
4. O comando de arranque é definido no Dockerfile: python railway_bot.py.

UTILIZAÇÃO
1. Abre uma conversa privada com o teu bot e envia /start.
2. O primeiro utilizador que iniciar o bot fica associado como proprietário.
3. Envia API ID, API Hash e número de telefone.
4. Envia o código de autenticação e, se pedido, a palavra-passe 2FA.
5. O bot passa a encaminhar as perguntas do CloneCat: ID da origem, destino,
   publicação, tópico e tipo de conteúdo.
6. /status mostra se existe uma execução ativa; /cancel pede cancelamento.

SEGURANÇA E LIMITAÇÕES
- O BOT_TOKEN é a única variável de ambiente obrigatória.
- As credenciais da conta são recolhidas na conversa privada e não são gravadas
  pelo wrapper em ficheiros. As mensagens de entrada são apagadas pelo bot,
  mas a entrega inicial passa pela infraestrutura do Telegram; isto não é um
  canal de autenticação de nível bancário. Usa um bot privado e não partilhes
  o link/token.
- O bot não substitui a conta de utilizador. A conta autenticada no Telethon
  precisa de acesso à origem e permissões no destino.
- O proprietário é guardado em /data/owner.json. Monta um Volume em /data para
  não perder a associação após reinícios. Sem Volume, o primeiro utilizador
  poderá reclamar o bot novamente após uma recriação do container.
- O resume e temporários também ficam em /data quando o Volume está montado.
- Railway não é uma boa opção para tarefas que precisem de armazenamento
  temporário ilimitado; monitoriza o espaço do Volume.
