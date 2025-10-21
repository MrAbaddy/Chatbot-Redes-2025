package br.ufsm.poli.csi.redes.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.SneakyThrows;
import br.ufsm.poli.csi.redes.model.Mensagem;
import br.ufsm.poli.csi.redes.model.Usuario;

import java.io.IOException;
import java.net.*;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class UDPServiceImpl implements UDPService {
    private final String prefixoRede;

    public UDPServiceImpl(String prefixoRede) {
        this.prefixoRede = prefixoRede;
        new Thread(new RecebeSonda()).start();
        new Thread(new EnviaSonda()).start();
        new Thread(new LimpaUsuariosInativos()).start();
    }

    private class EnviaSonda implements Runnable {
        @SneakyThrows
        @Override
        public void run() {
            while (true) {
                Thread.sleep(5000);
                if (usuario == null) {
                    continue;
                }
                Mensagem mensagem = new Mensagem();
                mensagem.setTipoMensagem(Mensagem.TipoMensagem.sonda);
                mensagem.setUsuario(usuario.getNome());
                mensagem.setStatus(usuario.getStatus().toString());
                ObjectMapper mapper = new ObjectMapper();
                String strMensagem = mapper.writeValueAsString(mensagem);
                byte[] bMensagem = strMensagem.getBytes();
                for (int i = 1; i < 255; i++) {
                    DatagramPacket packet = new DatagramPacket(
                            bMensagem,
                            bMensagem.length,
                            InetAddress.getByName(UDPServiceImpl.this.prefixoRede + "." + i),
                            8080
                    );
                    DatagramSocket socket = new DatagramSocket();
                    socket.send(packet);
                }
            }
        }
    }

    private class RecebeSonda implements Runnable {
        @SneakyThrows
        @Override
        public void run() {
            try (DatagramSocket socket = new DatagramSocket(8080)) {
                while (true) {
                    byte[] buf = new byte[1024];
                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
                    socket.receive(packet);
                    processarPacote(packet);
                }
            }
        }
    }

    private Usuario.StatusUsuario getStatusOrDefault(String statusString) {
        if (statusString == null || statusString.isEmpty()) {
            return Usuario.StatusUsuario.DISPONIVEL;
        }
        try {
            return Usuario.StatusUsuario.valueOf(statusString.toUpperCase());
        } catch (IllegalArgumentException e) {
            System.err.println("Status desconhecido recebido: " + statusString);
            return Usuario.StatusUsuario.DISPONIVEL;
        }
    }

    private void processarPacote(DatagramPacket packet) throws JsonProcessingException, UnknownHostException {
        String strMensagem = new String(packet.getData(), 0, packet.getLength());
        ObjectMapper mapper = new ObjectMapper();
        Mensagem mensagemRecebida = mapper.readValue(strMensagem, Mensagem.class);

        if (this.usuario != null && packet.getAddress().equals(this.usuario.getEndereco())) {
            return;
        }

        if (mensagemRecebida.getTipoMensagem() == Mensagem.TipoMensagem.sonda) {
            Usuario usuarioSonda = new Usuario();
            usuarioSonda.setNome(mensagemRecebida.getUsuario());
            usuarioSonda.setStatus(getStatusOrDefault(mensagemRecebida.getStatus()));
            usuarioSonda.setEndereco(packet.getAddress());

            ultimasSondas.put(usuarioSonda.getEndereco(), System.currentTimeMillis());
            usuariosOnline.put(usuarioSonda.getEndereco(), usuarioSonda);

            if (usuarioListener != null) {
                usuarioListener.usuarioAlterado(usuarioSonda);
            }
        } else if (mensagemRecebida.getTipoMensagem() == Mensagem.TipoMensagem.msg_individual ||
                mensagemRecebida.getTipoMensagem() == Mensagem.TipoMensagem.msg_grupo) {
            if (mensagemListener != null) {
                Usuario remetente = new Usuario();
                remetente.setNome(mensagemRecebida.getUsuario());
                remetente.setStatus(getStatusOrDefault(mensagemRecebida.getStatus()));
                remetente.setEndereco(packet.getAddress());
                boolean isChatGeral = mensagemRecebida.getTipoMensagem() == Mensagem.TipoMensagem.msg_grupo;
                mensagemListener.mensagemRecebida(mensagemRecebida.getMsg(), remetente, isChatGeral);
            }
        } else if (mensagemRecebida.getTipoMensagem() == Mensagem.TipoMensagem.fim_chat) {
            if (mensagemListener != null) {
                Usuario remetente = new Usuario();
                remetente.setNome(mensagemRecebida.getUsuario());
                remetente.setEndereco(packet.getAddress());
                mensagemListener.chatFechado(remetente);
            }
        }
    }

    private class LimpaUsuariosInativos implements Runnable {
        @SneakyThrows
        @Override
        public void run() {
            while (true) {
                Thread.sleep(10000);
                for (Map.Entry<InetAddress, Long> entry : ultimasSondas.entrySet()) {
                    InetAddress enderecoInativo = entry.getKey();
                    long ultimoTimestamp = entry.getValue();

                    long diferenca = System.currentTimeMillis() - ultimoTimestamp;
                    if (diferenca > 30000) {
                        Usuario remover = usuariosOnline.get(enderecoInativo);
                        if (remover != null && usuarioListener != null) {
                            usuarioListener.usuarioRemovido(remover);
                        }
                        usuariosOnline.remove(enderecoInativo);
                        ultimasSondas.remove(enderecoInativo);
                    }
                }
            }
        }
    }

    @Override
    public void enviarMensagem(String mensagem, Usuario destinatario, boolean chatGeral) throws IOException {
        Mensagem msg = new Mensagem();
        ObjectMapper mapper = new ObjectMapper();

        msg.setUsuario(usuario.getNome());
        msg.setMsg(mensagem);
        msg.setStatus(usuario.getStatus().toString());

        try (DatagramSocket socket = new DatagramSocket()) {
            if (chatGeral) {
                msg.setTipoMensagem(Mensagem.TipoMensagem.msg_grupo);
                String strMensagem = mapper.writeValueAsString(msg);
                byte[] bMensagem = strMensagem.getBytes();
                for (int i = 1; i < 255; i++) {
                    DatagramPacket packet = new DatagramPacket(
                            bMensagem,
                            bMensagem.length,
                            InetAddress.getByName(this.prefixoRede + "." + i),
                            8080
                    );
                    socket.send(packet);
                }
            } else {
                msg.setTipoMensagem(Mensagem.TipoMensagem.msg_individual);
                String strMensagem = mapper.writeValueAsString(msg);
                byte[] bMensagem = strMensagem.getBytes();
                DatagramPacket packet = new DatagramPacket(
                        bMensagem,
                        bMensagem.length,
                        InetAddress.getByAddress(destinatario.getEndereco().getAddress()),
                        8080
                );
                socket.send(packet);
            }
        }
    }

    @Override
    public void enviarFimChat(Usuario destinatario) throws IOException {
        Mensagem msg = new Mensagem();
        ObjectMapper mapper = new ObjectMapper();

        msg.setUsuario(usuario.getNome());
        msg.setTipoMensagem(Mensagem.TipoMensagem.fim_chat);

        try (DatagramSocket socket = new DatagramSocket()) {
            String strMensagem = mapper.writeValueAsString(msg);
            byte[] bMensagem = strMensagem.getBytes();
            DatagramPacket packet = new DatagramPacket(
                    bMensagem,
                    bMensagem.length,
                    InetAddress.getByAddress(destinatario.getEndereco().getAddress()),
                    8080
            );
            socket.send(packet);
        }
    }

    private final Map<InetAddress, Long> ultimasSondas = new ConcurrentHashMap<>();
    private final Map<InetAddress, Usuario> usuariosOnline = new ConcurrentHashMap<>();

    private Usuario usuario = null;

    @Override
    public void usuarioAlterado(Usuario usuario) {
        this.usuario = usuario;
    }

    private UDPServiceMensagemListener mensagemListener = null;

    @Override
    public void addListenerMensagem(UDPServiceMensagemListener listener) {
        this.mensagemListener = listener;
    }

    private UDPServiceUsuarioListener usuarioListener = null;

    @Override
    public void addListenerUsuario(UDPServiceUsuarioListener listener) {
        this.usuarioListener = listener;
    }
}

