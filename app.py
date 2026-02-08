import json
import os
import threading
import time
import queue
from datetime import datetime
from flask import Flask, request, jsonify, render_template, redirect, url_for, session, Response

app = Flask(__name__, static_folder='static', template_folder='templates')
app.secret_key = 'uma_chave_secreta_muito_segura' 
JSON_FILE = 'chamados.json'

# --- Variáveis Globais para Atualização em Tempo Real (SSE) ---
admin_queues = []
queues_lock = threading.Lock()

USERS = {
    
    #Usuários ADM
    
    "admin.gustavo": {"password": "1234", "is_admin": True},
    "admin.raissa": {"password": "1234", "is_admin": True},
    "admin.guilherme": {"password": "1234", "is_admin": True},
    "admin.wilson": {"password": "1234", "is_admin": True},
    "admin.ickson": {"password": "1234", "is_admin": True},
    
    #Usuários Solicitantes
    
    "alessandra.melo": {"password": "CT000028", "is_admin": False},
    "alex.santos": {"password": "CT000324", "is_admin": False},
    "amanda.lira": {"password": "CT000047", "is_admin": False},
    "ana.caroline": {"password": "CT000069", "is_admin": False},
    "ana.verissimo": {"password": "CT000302", "is_admin": False},
    "ana.dos": {"password": "CT000075", "is_admin": False},
    "anna.aoyama": {"password": "ESTCT032", "is_admin": False},
    "antonio.alves": {"password": "CT000322", "is_admin": False},
    "giovanna.miranda": {"password": "CT000186", "is_admin": False},
    "sabrina.lima": {"password": "CT000336", "is_admin": False},
    "bruna.avelino": {"password": "CT000319", "is_admin": False},
    "daisap": {"password": "CT000059", "is_admin": False},
    "dalyane.dourado": {"password": "CT000330", "is_admin": False},
    "daniela": {"password": "CT000413", "is_admin": False},
    "daniele.mera": {"password": "RJ001082", "is_admin": False},
    "deboraef": {"password": "CT000056", "is_admin": False},
    "diego.vieira": {"password": "CT000389", "is_admin": False},
    "diogo.anjos": {"password": "CT000218", "is_admin": False},
    "eliane.santos": {"password": "CT000215", "is_admin": False},
    "elisregine.silva": {"password": "CT000390", "is_admin": False},
    "felipe.castro": {"password": "CT000295", "is_admin": False},
    "felipe.barbosa": {"password": "CT000293", "is_admin": False},
    "fernanda.reis": {"password": "CT000027", "is_admin": False},
    "flavia.silva": {"password": "CT000085", "is_admin": False},
    "gabriela.santos": {"password": "CT000078", "is_admin": False},
    "gisele.gomes": {"password": "CT000307", "is_admin": False},
    "glasyellen.santana": {"password": "CT000017", "is_admin": False},
    "isa.mundim": {"password": "CT000033", "is_admin": False},
    "jessica.sampaio": {"password": "CT000079", "is_admin": False},
    "joao.sousa": {"password": "ESTCT028", "is_admin": False},
    "joao.dantas": {"password": "CT000174", "is_admin": False},
    "jose.roberto": {"password": "CT000037", "is_admin": False},
    "josimar.araujo": {"password": "CT000080", "is_admin": False},
    "juliana.franca": {"password": "CT000022", "is_admin": False},
    "keyla.rufino": {"password": "CT000052", "is_admin": False},
    "lais.lilma": {"password": "CT000334", "is_admin": False},
    "leonardofb": {"password": "CT000016", "is_admin": False},
    "leticia.souza": {"password": "ESTCT023", "is_admin": False},
    "leticia.roma": {"password": "ESTCT036", "is_admin": False},
    "lilia.siqueira": {"password": "ESTCT031", "is_admin": False},
    "lucas.melo": {"password": "ESTCT033", "is_admin": False},
    "marco.cerqueira": {"password": "CT000326", "is_admin": False},
    "maria.roseane": {"password": "CT000042", "is_admin": False},
    "maria.freitas": {"password": "ESTCT025", "is_admin": False},
    "mayara.gabriela": {"password": "CT000014", "is_admin": False},
    "mayara.soares": {"password": "CT000074", "is_admin": False},
    "nadiam": {"password": "CT000003", "is_admin": False},
    "pedro.souza": {"password": "CT000353", "is_admin": False},
    "rachel.santos": {"password": "ESTCT030", "is_admin": False},
    "rafael.aguiar": {"password": "CT000338", "is_admin": False},
    "robson.mata": {"password": "CT000105", "is_admin": False},
    "sandra.doria": {"password": "CT000195", "is_admin": False},
    "sandyelle.miranda": {"password": "CT000111", "is_admin": False},
    "victor.felipe": {"password": "ESTCT024", "is_admin": False},
    "victoria.maia": {"password": "ESTCT035", "is_admin": False},
    "wallison.barbosa": {"password": "CT000029", "is_admin": False},
    "yan.torres": {"password": "ESTCT034", "is_admin": False},
    "yohanna.alves": {"password": "ESTCT013", "is_admin": False},
    "rodrigo.brito": {"password": "CT000411", "is_admin": False},
    "milena.lemos": {"password": "ESTCT040", "is_admin": False},
    "marcos.alves": {"password": "CT000198", "is_admin": False},
    "werlonc": {"password": "DE001132", "is_admin": False},
    "fabricio.magalhaes": {"password": "DE003663", "is_admin": False},
    "denis.sousa": {"password": "DE003954", "is_admin": False},
    "wesley.martins": {"password": "CT000511", "is_admin": False},
}

# --- Funções de Persistência ---

def load_chamados():
    if not os.path.exists(JSON_FILE):
        save_chamados([])
        return []
    if os.path.getsize(JSON_FILE) == 0:
        return []
    try:
        with open(JSON_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return []

def save_chamados(chamados):
    try:
        with open(JSON_FILE, 'w', encoding='utf-8') as f:
            json.dump(chamados, f, indent=2, ensure_ascii=False)
    except Exception as e:
        print(f"Erro ao salvar: {e}")

def update_chamado(chamado_id, new_data):
    chamados = load_chamados()
    for i, chamado in enumerate(chamados):
        if chamado.get('id') == chamado_id:
            chamados[i].update(new_data)
            save_chamados(chamados)
            return True
    return False

# --- Rota de Tempo Real (SSE) ---

def event_stream(q):
    while True:
        try:
            event = q.get(timeout=20)
            yield f"data: {json.dumps(event)}\n\n"
        except queue.Empty:
            yield ": keep-alive\n\n"

@app.route('/stream')
def stream():
    if not session.get('logged_in') or not session.get('is_admin'):
        return Response("Acesso negado", status=403)
    q = queue.Queue()
    with queues_lock:
        admin_queues.append(q)
    def on_close():
        with queues_lock:
            if q in admin_queues:
                admin_queues.remove(q)
    response = Response(event_stream(q), mimetype="text/event-stream")
    response.call_on_close(on_close)
    return response

# --- Rotas de Navegação ---

@app.route('/')
def home():
    if 'logged_in' not in session or not session['logged_in']:
        return redirect(url_for('login'))
    return render_template('index.html')

@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        # Normaliza o input do usuário para minúsculas
        username_input = request.form.get('username', '').lower()
        password_input = request.form.get('password', '').lower()
        
        # Verifica se o usuário existe no dicionário USERS
        if username_input in USERS:
            user_data = USERS[username_input]
            # Compara a senha armazenada (convertida para minúsculas) com a senha digitada
            if user_data["password"].lower() == password_input:
                session["logged_in"] = True
                session["username"] = username_input
                session["is_admin"] = user_data["is_admin"]
                return redirect(url_for("home"))
                
        return render_template('login.html', error='Usuário ou senha inválidos.')
    return render_template('login.html')

@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('home'))

@app.route('/chamados')
def list_chamados():
    if 'logged_in' not in session or not session['logged_in']:
        return redirect(url_for('login'))
    all_chamados = load_chamados()
    
    # Filtros vindos da URL
    status_filter = request.args.get('status', 'Todos')
    departamento_filter = request.args.get('departamento', 'Todos')
    solicitante_filter = request.args.get('solicitante', 'Todos')
    responsavel_filter = request.args.get('responsavel', 'Todos') # Novo filtro por responsável
    
    filtered = all_chamados
    
    # Aplicação dos filtros
    if status_filter != 'Todos':
        filtered = [c for c in filtered if c.get('status') == status_filter]
    if departamento_filter != 'Todos':
        filtered = [c for c in filtered if c.get('departamento') == departamento_filter]
    if solicitante_filter != 'Todos':
        filtered = [c for c in filtered if c.get('criador') == solicitante_filter]
    if responsavel_filter != 'Todos':
        # Se o filtro for 'Nenhum', pegamos os chamados sem responsável
        if responsavel_filter == 'Nenhum':
            filtered = [c for c in filtered if not c.get('responsavel')]
        else:
            filtered = [c for c in filtered if c.get('responsavel') == responsavel_filter]

    # Lógica de visibilidade para 'Análise de Log'
    if not session.get('is_admin'):
        filtered = [c for c in filtered if not (c.get('departamento') == 'Log' and c.get('criador') != session.get('username'))]
    
    try:
        filtered.sort(key=lambda x: datetime.strptime(x['data'], "%Y-%m-%d %H:%M:%S"), reverse=True)
    except:
        pass
        
    # Listas para preencher os selects no template
    solicitantes_unicos = sorted(list(set([c.get('criador') for c in all_chamados if c.get('criador')])))
    responsaveis_unicos = sorted(list(set([c.get('responsavel') for c in all_chamados if c.get('responsavel')])))
    
    return render_template(
        "chamados.html", 
        chamados=filtered, 
        status_filter=status_filter, 
        departamento_filter=departamento_filter,
        solicitante_filter=solicitante_filter,
        responsavel_filter=responsavel_filter, # Passa o filtro atual
        solicitantes_unicos=solicitantes_unicos,
        responsaveis_unicos=responsaveis_unicos # Passa a lista de responsáveis
    )

# --- Rotas de API ---

@app.route('/api/chamados', methods=['POST'])
def api_register_chamado():
    if 'logged_in' not in session or not session['logged_in']:
        return jsonify({"success": False, "message": "Não logado"}), 401
    data = request.get_json()
    required = ["nome", "email", "departamento", "titulo", "descricao"]
    if not data or not all(k in data for k in required):
        return jsonify({"success": False, "message": "Dados incompletos"}), 400
    
    chamados = load_chamados()
    next_id = max([c.get('id', 0) for c in chamados], default=0) + 1
    novo_chamado = {
        "id": next_id,
        "nome": data["nome"],
        "email": data["email"],
        "departamento": data["departamento"],
        "titulo": data["titulo"],
        "descricao": data["descricao"],
        "prioridade": data.get("prioridade", "Média"),
        "data": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "status": "Aberto",
        "responsavel": None,
        "criador": session.get("username"), # Adicionado para controle de visibilidade
        "acompanhamentos": [] # Inicializa a lista de acompanhamentos
    }
    chamados.append(novo_chamado)
    save_chamados(chamados)

    event_data = {
        "id": novo_chamado["id"],
        "titulo": novo_chamado["titulo"],
        "nome": novo_chamado["nome"],
        "departamento": novo_chamado["departamento"]
    }
    with queues_lock:
        for q in admin_queues:
            q.put(event_data)
    
    return jsonify({"success": True, "message": "Chamado registrado!", "chamado": novo_chamado}), 201

@app.route('/api/mudar_status', methods=['POST'])
def api_mudar_status():
    if not session.get('is_admin'): return jsonify({'success': False}), 403
    data = request.get_json()
    chamado_id = data.get('chamado_id')
    novo_status = data.get('novo_status')
    
    chamados = load_chamados()
    chamado_atual = next((c for c in chamados if c.get('id') == chamado_id), None)
    
    if not chamado_atual:
        return jsonify({'success': False, 'message': 'Chamado não encontrado'}), 404
    
    # Se alguém tentar assumir um chamado que não está mais "Aberto"
    if novo_status == 'Em Andamento':
        if chamado_atual.get('status') != 'Aberto' or chamado_atual.get('responsavel') is not None:
            return jsonify({
                'success': False, 
                'message': f'Este chamado já foi assumido por {chamado_atual.get("responsavel")}.'
            }), 409 # Conflict
            
    update_data = {'status': novo_status}
    if novo_status == 'Em Andamento':
        update_data['responsavel'] = session.get('username')
        # REGISTRO DO HORÁRIO QUE O CHAMADO FOI ASSUMIDO
        update_data['data_assuncao'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    if update_chamado(chamado_id, update_data):
        return jsonify({'success': True, 'message': f'Você assumiu o chamado #{chamado_id}!'})
    return jsonify({'success': False, 'message': 'Erro ao atualizar status'}), 400

@app.route('/api/adicionar_acompanhamento', methods=['POST'])
def api_adicionar_acompanhamento():
    if not session.get('is_admin'): 
        return jsonify({'success': False, 'message': 'Acesso negado'}), 403
    
    data = request.get_json()
    chamado_id = data.get('chamado_id')
    mensagem = data.get('mensagem')
    
    if not mensagem:
        return jsonify({'success': False, 'message': 'Mensagem é obrigatória'}), 400
        
    chamados = load_chamados()
    for i, chamado in enumerate(chamados):
        if chamado.get('id') == chamado_id:
            if chamado.get('status') != 'Em Andamento':
                return jsonify({'success': False, 'message': 'O chamado deve estar em andamento para adicionar acompanhamentos'}), 400
            
            if 'acompanhamentos' not in chamados[i]:
                chamados[i]['acompanhamentos'] = []
                
            novo_acompanhamento = {
                "mensagem": mensagem,
                "data": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "autor": session.get('username')
            }
            chamados[i]['acompanhamentos'].append(novo_acompanhamento)
            save_chamados(chamados)
            return jsonify({'success': True, 'message': 'Acompanhamento adicionado!'})
            
    return jsonify({'success': False, 'message': 'Chamado não encontrado'}), 404

@app.route('/api/fechar_chamado', methods=['POST'])
def api_fechar_chamado():
    if not session.get('is_admin'): return jsonify({'success': False}), 403
    data = request.get_json()
    chamado_id = data.get('chamado_id')
    
    chamados = load_chamados()
    chamado_atual = next((c for c in chamados if c.get('id') == chamado_id), None)
    
    if not chamado_atual:
        return jsonify({'success': False, 'message': 'Chamado não encontrado'}), 404
    
    if chamado_atual.get('responsavel') != session.get('username'):
        return jsonify({'success': False, 'message': f'Apenas o responsável ({chamado_atual.get("responsavel")}) pode fechar este chamado.'}), 403

    update_data = {
        "status": "Fechado",
        "solucao": data.get("solucao"),
        "data_fechamento": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }
    if update_chamado(chamado_id, update_data):
        return jsonify({'success': True})
    return jsonify({'success': False}), 400

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
