package br.ufsm.poli.csi.redes;

import br.ufsm.poli.csi.redes.swing.ChatClientSwing;


import br.ufsm.poli.csi.redes.service.UDPService;
import br.ufsm.poli.csi.redes.service.UDPServiceImpl;

import javax.swing.*;
import java.net.UnknownHostException;

public class Main {
    public static void main(String[] args) throws UnknownHostException {
        String prefixoRede = JOptionPane.showInputDialog(null, "Digite o prefixo da sua rede (EX: 192.168.80)", "Definição de Rede Local", JOptionPane.QUESTION_MESSAGE);
        if (prefixoRede == null || prefixoRede.isEmpty()) {
            System.exit(0);
        }
        final UDPService udpService = new UDPServiceImpl(prefixoRede);
        new ChatClientSwing(udpService, prefixoRede);
    }
}