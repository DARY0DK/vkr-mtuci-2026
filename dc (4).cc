// dc.cc — Гибридная архитектура Spine-Leaf ЦОД (ns-3)
// Реализация: Temporal Splitting + TCO + PLR
// Исправления: Изоляция маршрутных плоскостей (SDN-сплиттинг) и ECMP
// ============================================================

#include "ns3/core-module.h"
#include "ns3/network-module.h"
#include "ns3/internet-module.h"
#include "ns3/point-to-point-module.h"
#include "ns3/applications-module.h"
#include "ns3/flow-monitor-module.h"
#include "ns3/ipv4-flow-classifier.h"
#include <fstream>
#include <vector>
#include <iostream>
#include <map>
#include <string>

using namespace ns3;

// --- ФИЗИЧЕСКИЕ ПАРАМЕТРЫ СРЕДЫ ---
double T_el = 0.002;
double T_opt = 0.0005;
double T_setup = 0.005;
double E_el_per_MB = 2.0;
double E_opt_per_MB = 1.0;
double simTime = 5.0;

Ptr<UniformRandomVariable> uv = CreateObject<UniformRandomVariable>();

void RunExperiment(double dataRateMbps, double pShort, int opticalSpines, std::ofstream &file) {
    int totalSpines = 4;
    int electricalSpines = totalSpines - opticalSpines;

    // Включаем ECMP для корректной балансировки нагрузки между спайнами
    Config::SetDefault("ns3::Ipv4GlobalRouting::RandomEcmpRouting", BooleanValue(true));

    // 1. Создание узлов (Изоляция SDN-плоскостей на уровне Leaf)
    NodeContainer servers; servers.Create(4);
    NodeContainer leafsEl; leafsEl.Create(2);   // Электрические Leaf
    NodeContainer leafsOpt; leafsOpt.Create(2); // Оптические Leaf
    NodeContainer spineEl, spineOpt;
    
    if (electricalSpines > 0) spineEl.Create(electricalSpines);
    if (opticalSpines > 0)    spineOpt.Create(opticalSpines);

    InternetStackHelper stack;
    stack.Install(servers);
    stack.Install(leafsEl);
    stack.Install(leafsOpt);
    if (electricalSpines > 0) stack.Install(spineEl);
    if (opticalSpines > 0)    stack.Install(spineOpt);

    // 2. Настройка каналов и жестких очередей (QoS DropTail)
    PointToPointHelper p2p_el;
    p2p_el.SetDeviceAttribute("DataRate", StringValue("10Gbps"));
    p2p_el.SetChannelAttribute("Delay", TimeValue(Seconds(T_el)));
    p2p_el.SetQueue("ns3::DropTailQueue", "MaxSize", StringValue("100p")); 

    PointToPointHelper p2p_opt;
    p2p_opt.SetDeviceAttribute("DataRate", StringValue("40Gbps"));
    p2p_opt.SetChannelAttribute("Delay", TimeValue(Seconds(T_opt)));
    p2p_opt.SetQueue("ns3::DropTailQueue", "MaxSize", StringValue("1000p")); 

    // 3. Раздача IP адресов
    Ipv4AddressHelper address;
    std::vector<Ipv4Address> serverIpsEl;
    std::vector<Ipv4Address> serverIpsOpt;
    int subnetCounter = 1;

    // Подключение серверов к Медному контуру (10.1.x.x)
    for (uint32_t i = 0; i < servers.GetN(); i++) {
        NetDeviceContainer d_el = p2p_el.Install(servers.Get(i), leafsEl.Get(i % 2));
        std::ostringstream s_el; s_el << "10.1." << subnetCounter++ << ".0";
        address.SetBase(s_el.str().c_str(), "255.255.255.252");
        serverIpsEl.push_back(address.Assign(d_el).GetAddress(0));
    }

    // Подключение серверов к Оптическому контуру (10.2.x.x)
    for (uint32_t i = 0; i < servers.GetN(); i++) {
        NetDeviceContainer d_opt = p2p_el.Install(servers.Get(i), leafsOpt.Get(i % 2));
        std::ostringstream s_opt; s_opt << "10.2." << subnetCounter++ << ".0";
        address.SetBase(s_opt.str().c_str(), "255.255.255.252");
        serverIpsOpt.push_back(address.Assign(d_opt).GetAddress(0));
    }

    // Линки Leaf -> Spine (Медь)
    if (electricalSpines > 0) {
        for (uint32_t i = 0; i < leafsEl.GetN(); i++) {
            for (uint32_t j = 0; j < spineEl.GetN(); j++) {
                NetDeviceContainer d = p2p_el.Install(leafsEl.Get(i), spineEl.Get(j));
                std::ostringstream s; s << "10.10." << subnetCounter++ << ".0";
                address.SetBase(s.str().c_str(), "255.255.255.252"); address.Assign(d);
            }
        }
    }

    // Линки Leaf -> Spine (Оптика)
    if (opticalSpines > 0) {
        for (uint32_t i = 0; i < leafsOpt.GetN(); i++) {
            for (uint32_t j = 0; j < spineOpt.GetN(); j++) {
                NetDeviceContainer d = p2p_opt.Install(leafsOpt.Get(i), spineOpt.Get(j));
                std::ostringstream s; s << "10.20." << subnetCounter++ << ".0";
                address.SetBase(s.str().c_str(), "255.255.255.252"); address.Assign(d);
            }
        }
    }

    Ipv4GlobalRoutingHelper::PopulateRoutingTables();

    // 4. ГЕНЕРАЦИЯ ТРАФИКА: РЕАЛИЗАЦИЯ TEMPORAL SPLITTING
    uint16_t portBase = 5000;
    
    // Инициализация Sink-приложений на серверах
    for (uint32_t i = 0; i < servers.GetN(); i++) {
        PacketSinkHelper sinkEl("ns3::UdpSocketFactory", InetSocketAddress(Ipv4Address::GetAny(), portBase));
        sinkEl.Install(servers.Get(i)).Start(Seconds(0.0));
        
        PacketSinkHelper sinkOpt("ns3::UdpSocketFactory", InetSocketAddress(Ipv4Address::GetAny(), portBase + 1));
        sinkOpt.Install(servers.Get(i)).Start(Seconds(0.0));
    }

    std::map<Ipv4Address, bool> isOpticalFlowDst;
    for(auto ip : serverIpsEl) isOpticalFlowDst[ip] = false;
    for(auto ip : serverIpsOpt) isOpticalFlowDst[ip] = true;

    // Расчет времени Фазы Детекции
    double thresholdMB = 1.0; 
    uint32_t thresholdBytes = thresholdMB * 1024 * 1024;
    double dataRateBps = dataRateMbps * 1000000.0;
    double timeToThreshold = (thresholdBytes * 8.0) / dataRateBps;

    for (uint32_t i = 0; i < servers.GetN(); i++) {
        bool isMouse = (uv->GetValue() < pShort); 
        uint32_t dstIndex = (i + 1) % servers.GetN();
        double start = 0.1 + i * 0.05;
        std::ostringstream rateStr; rateStr << dataRateMbps << "Mbps";

        if (opticalSpines == 0) {
            // Топология 100% медь: весь трафик через 10.1.x.x
            OnOffHelper onoff("ns3::UdpSocketFactory", InetSocketAddress(serverIpsEl[dstIndex], portBase));
            onoff.SetConstantRate(DataRate(rateStr.str()));
            onoff.SetAttribute("PacketSize", UintegerValue(1024));
            ApplicationContainer app = onoff.Install(servers.Get(i));
            app.Start(Seconds(start));
            app.Stop(Seconds(simTime));
            
        } else if (electricalSpines == 0) {
            // Топология 100% оптика: весь трафик через 10.2.x.x
            OnOffHelper onoff("ns3::UdpSocketFactory", InetSocketAddress(serverIpsOpt[dstIndex], portBase + 1));
            onoff.SetConstantRate(DataRate(rateStr.str()));
            onoff.SetAttribute("PacketSize", UintegerValue(1024));
            ApplicationContainer app = onoff.Install(servers.Get(i));
            app.Start(Seconds(start));
            app.Stop(Seconds(simTime));
            
        } else {
            // Гибридная архитектура
            if (isMouse) {
                // МЫШЬ: Только медный контур
                OnOffHelper onoff("ns3::UdpSocketFactory", InetSocketAddress(serverIpsEl[dstIndex], portBase));
                onoff.SetConstantRate(DataRate(rateStr.str()));
                onoff.SetAttribute("PacketSize", UintegerValue(1024));
                ApplicationContainer app = onoff.Install(servers.Get(i));
                app.Start(Seconds(start));
                app.Stop(Seconds(simTime));
            } else {
                // СЛОН: Temporal Splitting
                // Фаза 1 (Детекция) -> Медь
                OnOffHelper onoffEl("ns3::UdpSocketFactory", InetSocketAddress(serverIpsEl[dstIndex], portBase));
                onoffEl.SetConstantRate(DataRate(rateStr.str()));
                onoffEl.SetAttribute("PacketSize", UintegerValue(1024));
                ApplicationContainer appEl = onoffEl.Install(servers.Get(i));
                appEl.Start(Seconds(start));
                appEl.Stop(Seconds(start + timeToThreshold)); 

                // Фаза 2 и 3: Штраф реконфигурации и Оптический байпас
                OnOffHelper onoffOpt("ns3::UdpSocketFactory", InetSocketAddress(serverIpsOpt[dstIndex], portBase + 1));
                onoffOpt.SetConstantRate(DataRate(rateStr.str()));
                onoffOpt.SetAttribute("PacketSize", UintegerValue(1024));
                ApplicationContainer appOpt = onoffOpt.Install(servers.Get(i));
                appOpt.Start(Seconds(start + timeToThreshold + T_setup));
                appOpt.Stop(Seconds(simTime));
            }
        }
    }

    // 5. Запуск симуляции
    FlowMonitorHelper flowmon;
    Ptr<FlowMonitor> monitor = flowmon.InstallAll();
    Simulator::Stop(Seconds(simTime));
    Simulator::Run();
    monitor->CheckForLostPackets(); 

    // 6. Сбор статистики, Энергии и расчет макропараметров
    auto stats = monitor->GetFlowStats();
    auto classifier = DynamicCast<Ipv4FlowClassifier>(flowmon.GetClassifier());
    
    double totalDelay = 0.0;
    uint64_t totalPacketsRx = 0, totalTxPkts = 0, lostPackets = 0;
    double totalEnergyJoules = 0.0;

    for (auto &flow : stats) {
        totalTxPkts += flow.second.txPackets;
        lostPackets += (flow.second.txPackets - flow.second.rxPackets);
        
        if (flow.second.rxPackets > 0) {
            totalDelay += flow.second.delaySum.GetSeconds();
            totalPacketsRx += flow.second.rxPackets;
            
            Ipv4FlowClassifier::FiveTuple t = classifier->FindFlow(flow.first);
            double rxMB = flow.second.rxBytes / (1024.0 * 1024.0);
            
            // Расчет энергии строго по IP назначения (гарантирует точность Фазы 1 и Фазы 2)
            if (isOpticalFlowDst[t.destinationAddress]) {
                totalEnergyJoules += rxMB * E_opt_per_MB;
            } else {
                totalEnergyJoules += rxMB * E_el_per_MB;
            }
        }
    }

    double avgDelay = (totalPacketsRx > 0) ? (totalDelay / totalPacketsRx) : 0.0;
    double plr = (totalTxPkts > 0) ? 100.0 * lostPackets / totalTxPkts : 0.0;
    double totalEnergyKwh = totalEnergyJoules / 3.6e6; // Джоули в кВт*ч

    file << dataRateMbps << "," << pShort << "," << opticalSpines << "," << electricalSpines << ","
         << avgDelay << "," << lostPackets << "," << plr << "," 
         << totalEnergyJoules << "," << totalEnergyKwh << "\n";

    std::cout << "Load: " << dataRateMbps << " Mbps | OptSpines: " << opticalSpines 
              << " | ElSpines: " << electricalSpines
              << " | Delay: " << avgDelay << " s | Lost Pkts: " << lostPackets 
              << " (" << plr << "%) | Energy: " << totalEnergyJoules << " J (" 
              << totalEnergyKwh << " kWh)" << std::endl;

    Simulator::Destroy();
}

int main() {
    std::ofstream file("results_v5_fixed.csv");
    file << "Load_Mbps,p_Short,Opt_Spines,El_Spines,Avg_Delay,Lost_Packets,PLR_pct,Total_Energy_J,Energy_kWh\n";

    for (double load : {10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0}) {
        for (double p : {0.7, 0.9}) {
            for (int opt = 0; opt <= 4; opt++) {
                RunExperiment(load, p, opt, file);
            }
        }
    }
    file.close();
    std::cout << "\nСимуляция завершена. Данные сохранены.\n";
    return 0;
}